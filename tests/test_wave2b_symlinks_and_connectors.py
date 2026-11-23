"""Wave 2B regression tests for symlink guards (H15) and Python connectors (M15, M16, M22)."""

from __future__ import annotations

import hashlib
import json
import os
import sys
import types
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import openpyxl
import pandas as pd
import pytest

from dataloader.connectors import (
    futu_connector,
    ibkr_connector,
    xlsx_connector,
    yfinance_connector,
)
from runtime_contracts.provider_authority import MarketDataContractError


def _create_dir_link(target: Path, link: Path) -> None:
    """Create a real directory symlink or Windows NTFS junction without admin rights."""
    try:
        os.symlink(target, link, target_is_directory=True)
    except OSError:
        if os.name != "nt":
            raise
        import _winapi

        _winapi.CreateJunction(str(target), str(link))


def _create_file_link_or_patch(
    target: Path,
    link: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> Path:
    """Create a real file symlink, or copy + patch islink/is_symlink when unprivileged on Windows."""
    try:
        os.symlink(target, link)
        return link
    except OSError:
        if os.name != "nt":
            raise
        # On unprivileged Windows, simulate a file symlink where the unresolved
        # link path is flagged as a symlink while the resolved target is not.
        link.write_bytes(target.read_bytes())
        unresolved_key = os.path.normcase(os.path.abspath(str(link)))
        orig_os_islink = os.path.islink
        orig_path_is_symlink = Path.is_symlink

        def _islink(p: Any) -> bool:
            text = os.path.normcase(os.path.abspath(os.fspath(p)))
            if text.startswith("\\\\?\\"):
                text = text[4:]
            return text == unresolved_key or orig_os_islink(p)

        def _path_is_symlink(self: Path) -> bool:
            text = os.path.normcase(os.path.abspath(os.fspath(self)))
            if text.startswith("\\\\?\\"):
                text = text[4:]
            return text == unresolved_key or orig_path_is_symlink(self)

        monkeypatch.setattr(os.path, "islink", _islink)
        monkeypatch.setattr(Path, "is_symlink", _path_is_symlink)
        return link


# ---------------------------------------------------------------------------
# H15: Dead symlink guards after .resolve(strict=True)
# ---------------------------------------------------------------------------


def test_h15_replay_registry_metadata_rejects_symlinked_dir_and_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from app.runtime.runtime import AppRuntimeService

    workspace_root = tmp_path / "workspace"
    runtime = AppRuntimeService(workspace_root)
    app_root = Path(runtime.registry.app_paths["root"])
    real_dir = app_root / "real_inputs"
    real_dir.mkdir(parents=True)
    real_file = real_dir / "payload.bin"
    real_file.write_bytes(b"immutable-bytes")
    digest = "sha256:" + hashlib.sha256(real_file.read_bytes()).hexdigest()
    collection = real_dir / "collection.json"
    collection.write_text("{}", encoding="utf-8")

    # 1. Real directory link (symlink / NTFS junction) inside app_root
    linked_dir = app_root / "linked_inputs"
    _create_dir_link(real_dir, linked_dir)
    replay_dir_link = {
        "immutable_inputs": [
            {"path": str(linked_dir / "payload.bin"), "content_hash": digest}
        ],
        "request_collection_path": str(collection),
        "native_sha256": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
    }
    with pytest.raises(ValueError, match="symlink"):
        runtime._replay_registry_metadata(replay_dir_link)

    # 2. Symlinked request_collection_path
    replay_collection_link = {
        "immutable_inputs": [{"path": str(real_file), "content_hash": digest}],
        "request_collection_path": str(linked_dir / "collection.json"),
        "native_sha256": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
    }
    with pytest.raises(ValueError, match="symlink"):
        runtime._replay_registry_metadata(replay_collection_link)

    # 3. File symlink pointing to real_file inside app_root
    linked_file = _create_file_link_or_patch(
        real_file, real_dir / "linked_payload.bin", monkeypatch
    )
    replay_file_link = {
        "immutable_inputs": [{"path": str(linked_file), "content_hash": digest}],
        "request_collection_path": str(collection),
        "native_sha256": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
    }
    with pytest.raises(ValueError, match="symlink"):
        runtime._replay_registry_metadata(replay_file_link)


def test_h15_yfinance_download_rejects_symlinked_source_cache_unit_and_escaping_receipt(
    tmp_path: Path,
) -> None:
    cache_root = tmp_path / "cache"
    real_sub = cache_root / "real"
    real_sub.mkdir(parents=True)
    frame = pd.DataFrame(
        {
            "Open": [10.0],
            "High": [11.0],
            "Low": [9.0],
            "Close": [10.5],
            "Volume": [100.0],
        },
        index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")]),
    )
    real_parquet = real_sub / "unit.parquet"
    frame.to_parquet(real_parquet)
    sha = hashlib.sha256(real_parquet.read_bytes()).hexdigest()

    linked_sub = cache_root / "linked"
    _create_dir_link(real_sub, linked_sub)

    unit = {
        "window": {
            "start": "2024-01-02T00:00:00Z",
            "end_exclusive": "2024-01-03T00:00:00Z",
        }
    }
    bound_request = {
        "provider_source_cache_root": str(cache_root),
        "price_basis": "raw",
        "cash_quantity_capability": {
            "stock_price_basis_policy": {
                "schema_version": "stock_price_basis_policy.v2",
                "source_cache_units": [
                    {
                        "window": unit["window"],
                        "path": str(linked_sub / "unit.parquet"),
                        "sha256": sha,
                    }
                ],
            }
        },
    }
    with pytest.raises(ValueError, match="identity differs"):
        yfinance_connector._download(None, bound_request, unit, ["QQQ"])

    # Receipt whose relative_path escapes cache_root must be rejected
    outside = tmp_path / "outside.parquet"
    frame.to_parquet(outside)
    outside_sha = hashlib.sha256(outside.read_bytes()).hexdigest()
    params = {
        "provider": "yfinance",
        "symbols": ["QQQ"],
        "start": unit["window"]["start"],
        "end_exclusive": unit["window"]["end_exclusive"],
        "interval": "1d",
        "auto_adjust": False,
        "actions": False,
    }
    cache_key = hashlib.sha256(
        json.dumps(params, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    (cache_root / f"{cache_key}-escape.json").write_text(
        json.dumps(
            {
                "schema_version": "yfinance_source_cache.v1",
                "parameters": params,
                "relative_path": "../outside.parquet",
                "sha256": outside_sha,
                "retrieved_at_utc": "2024-01-03T00:00:00+00:00",
            }
        ),
        encoding="utf-8",
    )
    plain_request = {
        "provider_source_cache_root": str(cache_root),
        "price_basis": "raw",
    }
    with pytest.raises(ValueError, match="cache"):
        yfinance_connector._download(None, plain_request, unit, ["QQQ"])


def test_h15_yfinance_stock_basis_tee_finish_rejects_symlinked_tail(
    tmp_path: Path,
) -> None:
    real_dir = tmp_path / "real_tail"
    real_dir.mkdir()
    frame = pd.DataFrame(
        {
            "Open": [10.0],
            "High": [11.0],
            "Low": [9.0],
            "Close": [10.5],
            "Volume": [100.0],
            "Stock Splits": [0.0],
        },
        index=pd.DatetimeIndex([pd.Timestamp("2024-01-02")]),
    )
    tail_file = real_dir / "tail.parquet"
    frame.to_parquet(tail_file)
    sha = hashlib.sha256(tail_file.read_bytes()).hexdigest()

    linked_dir = tmp_path / "linked_tail"
    _create_dir_link(real_dir, linked_dir)

    tee = object.__new__(yfinance_connector._StockBasisActionTee)
    tee.authoring = False
    tee.request = {"symbols": ["QQQ"], "provider_source_cache_root": str(tmp_path)}
    tee.policy = {
        "basis_tail": {
            "path": str(linked_dir / "tail.parquet"),
            "sha256": sha,
        }
    }
    with pytest.raises(ValueError, match="identity differs"):
        tee.finish()


# ---------------------------------------------------------------------------
# M15: yfinance (symbol, field) MultiIndex Stock Splits guard
# ---------------------------------------------------------------------------


def test_m15_yfinance_disabled_actions_catches_splits_in_symbol_field_multiindex() -> None:
    index = pd.DatetimeIndex([pd.Timestamp("2024-01-02"), pd.Timestamp("2024-01-03")])
    columns = pd.MultiIndex.from_tuples(
        [
            ("QQQ", "Open"),
            ("QQQ", "High"),
            ("QQQ", "Low"),
            ("QQQ", "Close"),
            ("QQQ", "Volume"),
            ("QQQ", "Stock Splits"),
        ]
    )
    frame = pd.DataFrame(
        [
            [100.0, 105.0, 99.0, 102.0, 1000.0, 0.0],
            [51.0, 53.0, 50.0, 52.0, 2000.0, 2.0],
        ],
        index=index,
        columns=columns,
    )
    request = {
        "stream_role": "execution",
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "window": {
            "start": "2024-01-02T00:00:00Z",
            "end_exclusive": "2024-01-04T00:00:00Z",
        },
        "cash_quantity_capability": {
            "corporate_actions": {"mode": "disabled"},
        },
    }
    with pytest.raises(MarketDataContractError) as exc_info:
        yfinance_connector._rows_from_frame(
            frame,
            symbols=["QQQ"],
            request=request,
            source_unit_id="u1",
            source_unit_ordinal=1,
        )
    assert exc_info.value.code == "disabled_actions_known_split_unresolved"


# ---------------------------------------------------------------------------
# M16: IBKR dynamic request params & IBKR/FUTU run_ingress cleanup
# ---------------------------------------------------------------------------


@dataclass
class _FakeIBKRContract:
    symbol: str
    exchange: str = "SMART"
    currency: str = "USD"
    conId: int = 0


def _ibkr_request(
    *,
    start: str = "2024-01-02T00:00:00Z",
    end: str = "2024-01-05T00:00:00Z",
    bar_spec: dict[str, Any] | None = None,
    price_basis: str = "split_adjusted",
) -> dict[str, Any]:
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": "ibkr-m16-test",
        "provider_id": "ibkr",
        "connector_id": "ibkr_python_v1",
        "stream_role": "execution",
        "window": {
            "start": start,
            "end_exclusive": end,
            "boundary": "left_closed_right_open",
        },
        "symbols": ["QQQ"],
        "bar_spec": bar_spec or {"aggregation": "time", "step": 1, "unit": "hour"},
        "price_basis": price_basis,
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "availability_assumption": None,
        "feature_id": None,
        "provider_options": {},
    }


def test_m16_ibkr_derives_duration_bar_size_and_what_to_show(tmp_path: Path) -> None:
    captured_kwargs: dict[str, Any] = {}

    class Client:
        disconnected = False

        @staticmethod
        def qualifyContracts(contract: _FakeIBKRContract) -> list[_FakeIBKRContract]:
            contract.conId = 42
            return [contract]

        @staticmethod
        def reqHistoricalData(contract: _FakeIBKRContract, **kwargs: Any) -> list[Any]:
            captured_kwargs.update(kwargs)
            return [
                SimpleNamespace(
                    date=datetime(2024, 1, 2, 15, 30, tzinfo=timezone.utc),
                    open=10.0,
                    high=11.0,
                    low=9.5,
                    close=10.5,
                    volume=500.0,
                )
            ]

        def disconnect(self) -> None:
            self.disconnected = True

    client = Client()
    ibkr_connector.produce_transport(
        _ibkr_request(
            start="2024-01-02T00:00:00Z",
            end="2024-01-05T00:00:00Z",
            bar_spec={"aggregation": "time", "step": 1, "unit": "hour"},
            price_basis="split_adjusted",
        ),
        scratch_root=tmp_path,
        client=client,
        contract_factory=_FakeIBKRContract,
        cancellation_check=lambda: False,
    )
    assert captured_kwargs["durationStr"] == "3 D"
    assert captured_kwargs["barSizeSetting"] == "1 hour"
    assert captured_kwargs["whatToShow"] == "TRADES"
    assert client.disconnected


@pytest.mark.parametrize(
    ("bar_spec", "price_basis"),
    [
        ({"aggregation": "time", "step": 7, "unit": "minute"}, "split_adjusted"),
        ({"aggregation": "time", "step": 1, "unit": "day"}, "unsupported_basis"),
    ],
)
def test_m16_ibkr_rejects_unsupported_bar_spec_or_price_basis(
    tmp_path: Path,
    bar_spec: dict[str, Any],
    price_basis: str,
) -> None:
    class Client:
        disconnected = False

        @staticmethod
        def qualifyContracts(contract: _FakeIBKRContract) -> list[_FakeIBKRContract]:
            contract.conId = 42
            return [contract]

        @staticmethod
        def reqHistoricalData(*_args: Any, **_kwargs: Any) -> list[Any]:
            raise AssertionError("reqHistoricalData must not be called on invalid spec")

        def disconnect(self) -> None:
            self.disconnected = True

    client = Client()
    with pytest.raises(MarketDataContractError):
        ibkr_connector.produce_transport(
            _ibkr_request(bar_spec=bar_spec, price_basis=price_basis),
            scratch_root=tmp_path,
            client=client,
            contract_factory=_FakeIBKRContract,
            cancellation_check=lambda: False,
        )
    assert client.disconnected


def test_m16_ibkr_and_futu_run_ingress_cleanup_on_early_setup_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Mock ib_insync module
    ib_events: list[str] = []

    class FakeIB:
        def connect(self, *_args: Any, **_kwargs: Any) -> None:
            ib_events.append("connect")

        def disconnect(self) -> None:
            ib_events.append("disconnect")

    fake_ib_mod = types.ModuleType("ib_insync")
    fake_ib_mod.IB = FakeIB  # type: ignore[attr-defined]
    fake_ib_mod.Stock = _FakeIBKRContract  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "ib_insync", fake_ib_mod)
    monkeypatch.setattr(
        ibkr_connector,
        "run_python_arrow_ingress",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("early setup fail")),
    )
    with pytest.raises(RuntimeError, match="early setup fail"):
        ibkr_connector.run_ingress(_ibkr_request())
    assert ib_events == ["connect", "disconnect"]

    # Mock futu module
    futu_events: list[str] = []

    class FakeQuoteContext:
        def __init__(self, **_kwargs: Any) -> None:
            futu_events.append("open")

        def close(self) -> None:
            futu_events.append("close")

    fake_futu_mod = types.ModuleType("futu")
    fake_futu_mod.OpenQuoteContext = FakeQuoteContext  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "futu", fake_futu_mod)
    monkeypatch.setattr(
        futu_connector,
        "run_python_arrow_ingress",
        lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("futu early fail")),
    )
    with pytest.raises(RuntimeError, match="futu early fail"):
        futu_connector.run_ingress({"provider_options": {}})
    assert futu_events == ["open", "close"]


# ---------------------------------------------------------------------------
# M22: xlsx_connector case-insensitive symbols, short-row guard & finite floats
# ---------------------------------------------------------------------------


def _xlsx_canonical_request(path: Path, symbols: list[str]) -> dict[str, Any]:
    return {
        "schema_version": "python_connector_request.v1",
        "request_id": "xlsx-m22",
        "provider_id": "xlsx",
        "connector_id": "xlsx_python_v1",
        "stream_role": "execution",
        "execution_contract": "canonical_ohlcv_v1",
        "window": {
            "start": "2024-01-01T00:00:00Z",
            "end_exclusive": "2024-01-05T00:00:00Z",
            "boundary": "left_closed_right_open",
        },
        "symbols": symbols,
        "bar_spec": {"aggregation": "time", "step": 1, "unit": "day"},
        "price_basis": "raw",
        "source_calendar_id": "XNYS",
        "native_timezone": "America/New_York",
        "provider_options": {"path": str(path), "sheet": "ohlcv"},
    }


def test_m22_xlsx_matches_lowercase_symbol_and_emits_canonical_symbol(
    tmp_path: Path,
) -> None:
    source = tmp_path / "canonical.xlsx"
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "ohlcv"
    ws.append(("Time", "Symbol", "Open", "High", "Low", "Close", "Volume"))
    ws.append(("2024-01-02", "AAPL", 100.0, 105.0, 99.0, 102.0, 1000.0))
    wb.save(source)

    rows = xlsx_connector._transport_rows(
        [("2024-01-02", "AAPL", 100.0, 105.0, 99.0, 102.0, 1000.0)],
        header=("Time", "Symbol", "Open", "High", "Low", "Close", "Volume"),
        request=_xlsx_canonical_request(source, ["aapl"]),
    )
    assert len(rows) == 1
    assert rows[0]["symbol"] == "aapl"


def test_m22_xlsx_guards_short_rows_and_non_finite_cells(tmp_path: Path) -> None:
    source = tmp_path / "short.xlsx"

    # Short row in canonical OHLCV (missing trailing Volume cell)
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", "AAPL", 100.0, 105.0, 99.0, 102.0)],
            header=("Time", "Symbol", "Open", "High", "Low", "Close", "Volume"),
            request=_xlsx_canonical_request(source, ["AAPL"]),
        )

    # NaN in canonical OHLCV
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", "AAPL", 100.0, float("nan"), 99.0, 102.0, 1000.0)],
            header=("Time", "Symbol", "Open", "High", "Low", "Close", "Volume"),
            request=_xlsx_canonical_request(source, ["AAPL"]),
        )

    # Wide-table short row, non-numeric, and NaN
    wide_req = {
        "stream_role": "execution",
        "symbols": ["qqq"],
        "provider_options": {"path": str(source), "sheet": "prices"},
    }
    # Case-insensitive wide header match
    wide_rows = xlsx_connector._transport_rows(
        [("2024-01-02", 100.0)],
        header=("Time", "QQQ"),
        request=wide_req,
    )
    assert wide_rows[0]["symbol"] == "qqq"

    # Short row in wide table
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02",)],
            header=("Time", "QQQ"),
            request=wide_req,
        )

    # Non-numeric in wide table
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", "not-a-number")],
            header=("Time", "QQQ"),
            request=wide_req,
        )

    # NaN in wide table
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", float("nan"))],
            header=("Time", "QQQ"),
            request=wide_req,
        )

    # Reference explicit_column short row & NaN
    ref_req = {
        "stream_role": "reference",
        "feature_id": "f1",
        "symbols": ["REF"],
        "availability_assumption": {"model": "explicit_column"},
        "provider_options": {
            "path": str(source),
            "sheet": "ref",
            "event_time_column": "event",
            "available_time_column": "avail",
            "value_column": "val",
        },
    }
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", "2024-01-02T07:00:00Z")],
            header=("event", "avail", "val"),
            request=ref_req,
        )
    with pytest.raises(MarketDataContractError):
        xlsx_connector._transport_rows(
            [("2024-01-02", "2024-01-02T07:00:00Z", float("inf"))],
            header=("event", "avail", "val"),
            request=ref_req,
        )
