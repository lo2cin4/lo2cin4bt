"""Bounded yfinance acquisition adapter for Rust-certified Arrow ingress."""

from __future__ import annotations

import threading
import hashlib
from io import BytesIO
import os
import json
from datetime import timezone
from datetime import datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any, Callable, Mapping

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from dataloader.connectors.arrow_ingress import (
    PRODUCTION_BATCH_ROWS,
    PRODUCTION_MAX_LIVE_BYTES,
    PythonLiveByteLedger,
    TransportSession,
    _transport_session_windows,
    normalize_provider_event_key,
    new_arrow_builder,
    new_ipc_writer,
    reference_availability_evidence,
    run_python_arrow_ingress,
)
from dataloader.cash_execution_evidence import (
    CashInstrumentTerms,
    materialize_cash_execution_evidence_v3,
)
from runtime_contracts.provider_authority import MarketDataContractError
from runtime_contracts.windows_path_io import (
    assert_no_symlink_ancestry,
    io_path,
    is_file,
    is_symlink,
    read_bytes,
    read_text,
)


PROVIDER_ID = "yfinance"
CONNECTOR_ID = "yfinance_python_v1"
MAX_NATIVE_RESPONSE_BYTES = PRODUCTION_MAX_LIVE_BYTES
_YFINANCE_DOWNLOAD_LOCK = threading.RLock()
TEST_NATIVE_ERROR = SimpleNamespace(kind="timeout", message="provider timed out")


def _new_arrow_builder(*args: Any, **kwargs: Any) -> Any:
    return new_arrow_builder(*args, **kwargs)


def _new_ipc_writer(*args: Any, **kwargs: Any) -> Any:
    return new_ipc_writer(*args, **kwargs)


def _parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _time_text(value: datetime) -> str:
    return value.isoformat().replace("+00:00", "Z")


def plan_safe_request_units(
    request: Mapping[str, Any], *, reservation_ledger: Any | None = None
) -> list[dict[str, Any]]:
    """Cover the full symbol/window product in fixed, conservatively safe units."""

    start = _parse_time(str(request["window"]["start"]))
    end = _parse_time(str(request["window"]["end_exclusive"]))
    symbols = list(request["symbols"])
    units: list[dict[str, Any]] = []
    cursor = start
    while cursor < end:
        next_cursor = min(cursor + timedelta(days=366), end)
        estimated_sessions = max(1, (next_cursor - cursor).days)
        symbol_limit = max(1, PRODUCTION_BATCH_ROWS // estimated_sessions)
        for offset in range(0, len(symbols), symbol_limit):
            unit_symbols = symbols[offset : offset + symbol_limit]
            rows = estimated_sessions * len(unit_symbols)
            estimated_bytes = min(MAX_NATIVE_RESPONSE_BYTES, max(1024, rows * 256))
            reservation_id = f"{offset}:{_time_text(cursor)}:{_time_text(next_cursor)}"
            reservation = None
            if reservation_ledger is not None:
                reservation = reservation_ledger.reserve(reservation_id)
            try:
                units.append(
                    {
                        "window": {
                            "start": _time_text(cursor),
                            "end_exclusive": _time_text(next_cursor),
                            "boundary": "left_closed_right_open",
                        },
                        "symbols": unit_symbols,
                        "estimated_sessions": estimated_sessions,
                        "estimated_native_rows": rows,
                        "estimated_native_bytes": estimated_bytes,
                    }
                )
            finally:
                if reservation_ledger is not None:
                    reservation_ledger.release(reservation)
        cursor = next_cursor
    return units


def _native_symbols(frame: pd.DataFrame) -> list[str]:
    if not isinstance(frame.columns, pd.MultiIndex):
        return []
    fields = {"Open", "High", "Low", "Close", "Volume"}
    level0 = {str(item) for item in frame.columns.get_level_values(0)}
    symbol_level = 1 if fields & level0 else 0
    return list(
        dict.fromkeys(
            str(item) for item in frame.columns.get_level_values(symbol_level)
        )
    )


def _has_field(frame: pd.DataFrame, field: str, symbol: str) -> bool:
    if isinstance(frame.columns, pd.MultiIndex):
        return (field, symbol) in frame.columns or (symbol, field) in frame.columns
    return field in frame.columns


def _series(frame: pd.DataFrame, field: str, symbol: str) -> pd.Series:
    if isinstance(frame.columns, pd.MultiIndex):
        if (field, symbol) in frame.columns:
            return frame[(field, symbol)]
        if (symbol, field) in frame.columns:
            return frame[(symbol, field)]
    if field in frame.columns:
        return frame[field]
    raise MarketDataContractError(
        "yfinance_native_schema_invalid",
        f"yfinance response is missing {field} for {symbol}",
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID, "symbol": symbol, "field": field},
    )


def _rows_from_frame(
    frame: pd.DataFrame,
    *,
    symbols: list[str],
    request: Mapping[str, Any],
    source_unit_id: str,
    source_unit_ordinal: int,
    source_window_end: str | None = None,
) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    ordinal = 0
    reference = request["stream_role"] == "reference"
    prepared: list[tuple[str, dict[str, pd.Series], pd.Series]] = []
    for symbol in symbols:
        fields = {
            name: _series(frame, name, symbol)
            for name in ("Open", "High", "Low", "Close", "Volume")
        }
        values = pd.DataFrame(
            {
                "open": pd.to_numeric(fields["Open"], errors="coerce"),
                "high": pd.to_numeric(fields["High"], errors="coerce"),
                "low": pd.to_numeric(fields["Low"], errors="coerce"),
                "close": pd.to_numeric(fields["Close"], errors="coerce"),
                "volume": pd.to_numeric(fields["Volume"], errors="coerce"),
            },
            index=frame.index,
        )
        finite = np.isfinite(values.to_numpy(dtype=float)).all(axis=1)
        # Keep structural OHLC bounds in the Rust canonical validator.  The
        # Python edge only decides whether a row is available; duplicating the
        # invariant here would create a second authority and change existing
        # connector error semantics.
        valid = finite & (values["volume"] >= 0)
        valid_positions = np.flatnonzero(valid)
        if valid_positions.size == 0:
            if (
                not reference
                and request.get("start_policy") == "common_available"
                and source_window_end
                and request.get("financial_start")
                and _parse_time(source_window_end)
                <= _parse_time(str(request["financial_start"]))
            ):
                continue  # No fabricated prehistory rows; finance-unit emptiness remains an error.
            raise MarketDataContractError(
                "yfinance_no_valid_ohlcv",
                f"yfinance returned no valid OHLCV rows for {symbol}",
                provider=PROVIDER_ID,
                details={"symbol": symbol},
            )
        capability = request.get("cash_quantity_capability") or {}
        override = capability.get("instrument_policies", {}).get(symbol, {})
        actions = override.get(
            "corporate_actions", capability.get("corporate_actions", {})
        )
        if (
            not reference
            and actions.get("mode") == "disabled"
            and _has_field(frame, "Stock Splits", symbol)
        ):
            known_splits = _series(frame, "Stock Splits", symbol)
            if (known_splits.fillna(0) != 0).any():
                raise MarketDataContractError(
                    "disabled_actions_known_split_unresolved",
                    "disabled actions cannot bypass known share-unit changes",
                    provider=PROVIDER_ID,
                )
        stock = override.get(
            "stock_price_basis_policy", capability.get("stock_price_basis_policy")
        )
        if isinstance(stock, Mapping) and not reference:
            names = ["Stock Splits"]
            if stock["decision_basis"] != "raw":
                names.append("Adj Close")
            dividends = actions.get("dividends", {}).get("mode", actions.get("mode"))
            if dividends == "source_required":
                names.append("Dividends")
            fields.update({name: _series(frame, name, symbol) for name in names})
            if any(fields[name].iloc[valid_positions].isna().any() for name in names):
                raise ValueError("stock required source fields contain unknown values")
            if (
                stock["provider_quote_basis"] == "provider_split_adjusted"
                and (fields["Stock Splits"].iloc[valid_positions] != 0).any()
                and not (
                    stock.get("schema_version")
                    in {"stock_price_basis_authoring.v2", "stock_price_basis_policy.v3"}
                    and stock.get("execution_transform")
                    == "restore_historical_share_units"
                    and stock.get("source_unit_policy")
                    == "split_adjusted_prices_dividends_volume_to_asof.v1"
                    and stock.get("derived_price_normalization")
                    == "simulation_price_grid_half_up.v1"
                )
            ):
                raise ValueError("execution_basis_unresolved")
            if (
                actions.get("splits", {}).get("mode") == "verified_none"
                and (fields["Stock Splits"].iloc[valid_positions] != 0).any()
            ):
                raise ValueError("split_verified_none_contradicted")
        prepared.append((symbol, fields, pd.Series(valid, index=frame.index)))
    if not prepared:
        return []
    common_start = None
    if request.get("start_policy") == "common_available":
        common_start = max(
            valid.index[np.flatnonzero(valid)[0]] for _, _, valid in prepared
        )
    for symbol, fields, valid in prepared:
        invalid_after_start = ~valid
        if common_start is not None:
            invalid_after_start &= frame.index >= common_start
        if invalid_after_start.any():
            first_invalid = frame.index[np.flatnonzero(invalid_after_start)[0]]
            raise MarketDataContractError(
                "yfinance_invalid_ohlcv",
                f"yfinance returned invalid OHLCV values for {symbol}",
                provider=PROVIDER_ID,
                details={"symbol": symbol, "event_time": str(first_invalid)},
            )
        for key in frame.index:
            if common_start is not None and key < common_start:
                continue
            ordinal += 1
            event_key = normalize_provider_event_key(key, request)
            if reference:
                rows.append(
                    {
                        "source_unit_id": source_unit_id,
                        "source_unit_ordinal": source_unit_ordinal,
                        "feature_id": str(request["feature_id"]),
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "value": float(fields["Close"].loc[key]),
                        "availability_evidence": reference_availability_evidence(
                            request
                        ),
                        "native_row_ordinal": ordinal,
                    }
                )
            else:
                rows.append(
                    {
                        "source_unit_id": source_unit_id,
                        "source_unit_ordinal": source_unit_ordinal,
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "open": float(fields["Open"].loc[key]),
                        "high": float(fields["High"].loc[key]),
                        "low": float(fields["Low"].loc[key]),
                        "close": float(fields["Close"].loc[key]),
                        "volume": float(fields["Volume"].loc[key]),
                        "native_row_ordinal": ordinal,
                    }
                )
    stock = (request.get("cash_quantity_capability") or {}).get(
        "stock_price_basis_policy"
    )
    if isinstance(stock, Mapping) and not reference:
        keys = {normalize_provider_event_key(key, request): key for key in frame.index}
        for row in rows:
            symbol = row["symbol"]
            key = keys[row["native_event_key"]]
            row["stock_basis_action"] = {
                "adj_close": _optional_stock_value(frame, "Adj Close", symbol, key),
                "dividends": _optional_stock_value(frame, "Dividends", symbol, key),
                "stock_splits": _optional_stock_value(
                    frame, "Stock Splits", symbol, key
                ),
                "source_input_sha256": str(
                    frame.attrs.get("stock_source_sha256") or ""
                ),
            }
    return rows


def _frame_native_size(frame: pd.DataFrame, symbol_count: int) -> tuple[int, int]:
    rows = len(frame) * max(1, symbol_count)
    byte_count = int(frame.memory_usage(index=True, deep=True).sum())
    return rows, byte_count


def _enforce_native_cap(rows: int, byte_count: int) -> None:
    if rows > PRODUCTION_BATCH_ROWS:
        raise MarketDataContractError(
            "python_connector_native_row_limit_exceeded",
            "yfinance response exceeds the fixed native row limit",
            provider=PROVIDER_ID,
            details={"observed_rows": rows, "limit_rows": PRODUCTION_BATCH_ROWS},
        )
    if byte_count > MAX_NATIVE_RESPONSE_BYTES:
        raise MarketDataContractError(
            "python_connector_native_byte_limit_exceeded",
            "yfinance response exceeds the fixed native byte limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": byte_count,
                "limit_bytes": MAX_NATIVE_RESPONSE_BYTES,
            },
        )


def _attempt(
    request: Mapping[str, Any],
    unit: Mapping[str, Any],
    symbols: list[str],
    reason: str,
    outcome: str,
    ordinal: int,
) -> dict[str, Any]:
    return {
        "attempt_ordinal": ordinal,
        "connector_id": CONNECTOR_ID,
        "endpoint_family": "yfinance.download",
        "window": unit["window"],
        "symbols": symbols,
        "price_basis": request["price_basis"],
        "reason": reason,
        "outcome": outcome,
    }


def verify_benchmark_stock_identity(symbol: str, currency: str, timezone: str) -> None:
    import yfinance

    with _YFINANCE_DOWNLOAD_LOCK:
        metadata = yfinance.Ticker(symbol).get_history_metadata()
    if (metadata.get("symbol") != symbol or metadata.get("currency") != currency
            or metadata.get("exchangeTimezoneName") != timezone
            or metadata.get("instrumentType") not in {"EQUITY", "ETF"}):
        raise ValueError("yfinance benchmark instrument identity, currency or time zone differs")


def _download(
    client: Any, request: Mapping[str, Any], unit: Mapping[str, Any], symbols: list[str]
) -> pd.DataFrame:
    # yfinance rejects a literal trailing ``Z`` in some released versions even
    # though the connector contract uses UTC ISO-8601 windows.  Convert the
    # fixed contract window to timezone-aware Python datetimes at this boundary;
    # the requested window and identity remain unchanged.
    start = pd.Timestamp(unit["window"]["start"]).to_pydatetime()
    end = pd.Timestamp(unit["window"]["end_exclusive"]).to_pydatetime()
    stock = (request.get("cash_quantity_capability") or {}).get(
        "stock_price_basis_policy"
    )
    if isinstance(stock, Mapping) and stock.get("schema_version") not in {
        "stock_price_basis_authoring.v1",
        "stock_price_basis_authoring.v2",
    }:

        def cache_boundary(value):
            stamp = pd.Timestamp(value)
            return (
                stamp.tz_localize("UTC")
                if stamp.tzinfo is None
                else stamp.tz_convert("UTC")
            )

        cache_root = (
            Path(request["provider_source_cache_root"])
            if request.get("provider_source_cache_root")
            else None
        )
        for cached in stock.get("source_cache_units", []):
            if cache_boundary(cached.get("window", {}).get("start")) == cache_boundary(
                unit["window"]["start"]
            ) and cache_boundary(
                cached.get("window", {}).get("end_exclusive")
            ) == cache_boundary(unit["window"]["end_exclusive"]):
                path = assert_no_symlink_ancestry(
                    cached["path"],
                    root=cache_root,
                    error_message="stock accepted source cache identity differs",
                )
                source = read_bytes(path)
                if hashlib.sha256(source).hexdigest() != cached["sha256"]:
                    raise ValueError("stock accepted source cache identity differs")
                frame = pd.read_parquet(BytesIO(source))
                frame.attrs["stock_source_sha256"] = cached["sha256"]
                return frame
        raise ValueError(
            "stock source cache does not cover the exact bounded request unit"
        )
    actions = (request.get("cash_quantity_capability") or {}).get(
        "corporate_actions"
    ) or {}
    stock_authoring = isinstance(stock, Mapping) and stock.get("schema_version") in {
        "stock_price_basis_authoring.v1",
        "stock_price_basis_authoring.v2",
    }
    need_actions = (
        stock_authoring
        or actions.get("mode") == "source_required"
        or actions.get("dividends", {}).get("mode") == "source_required"
        or actions.get("splits", {}).get("mode") == "source_required"
    )
    parameters = {
        "provider": "yfinance",
        "symbols": symbols,
        "start": unit["window"]["start"],
        "end_exclusive": unit["window"]["end_exclusive"],
        "interval": "1d",
        "auto_adjust": (
            False
            if stock_authoring
            else request["price_basis"] == "split_dividend_adjusted"
        ),
        "actions": need_actions,
    }
    if stock_authoring:
        parameters["basis_asof_utc_date"] = (
            request.get("stock_retrieval_asof_date")
            or datetime.now(timezone.utc).date().isoformat()
        )
    root = (
        Path(request["provider_source_cache_root"])
        if request.get("provider_source_cache_root")
        else None
    )
    cache_key = hashlib.sha256(
        json.dumps(parameters, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    if root is not None:
        Path(io_path(root)).mkdir(parents=True, exist_ok=True)
        resolved_root = assert_no_symlink_ancestry(
            root, error_message="yfinance source cache root contains a symlink"
        )
        receipts: list[tuple[dict[str, Any], Path]] = []
        for receipt_path in Path(io_path(root)).glob(cache_key + "-*.json"):
            if is_symlink(receipt_path):
                raise ValueError("yfinance source cache receipt is a symlink")
            receipt = json.loads(read_text(receipt_path, encoding="utf-8"))
            rel_raw = receipt.get("relative_path")
            if (
                not isinstance(rel_raw, str)
                or not rel_raw.strip()
                or Path(rel_raw).is_absolute()
                or ".." in Path(rel_raw).parts
            ):
                raise ValueError("yfinance source cache receipt escapes cache root")
            raw_source = root / rel_raw
            if not os.path.exists(io_path(raw_source)):
                if is_symlink(raw_source):
                    raise ValueError("yfinance source cache entry is a symlink")
                continue
            source_path = assert_no_symlink_ancestry(
                raw_source,
                root=root,
                error_message="yfinance source cache entry contains a symlink",
            )
            try:
                source_path.relative_to(resolved_root)
            except ValueError as exc:
                raise ValueError(
                    "yfinance source cache receipt escapes cache root"
                ) from exc
            if (
                receipt.get("schema_version") == "yfinance_source_cache.v1"
                and receipt.get("parameters") == parameters
                and is_file(source_path)
            ):
                receipts.append((receipt, source_path))
        # Decode the exact bytes that were hashed and stop at the first verified
        # newest match. Older receipts need no Parquet read or content hash.
        for receipt, verified_source_path in sorted(
            receipts,
            key=lambda item: (item[0]["retrieved_at_utc"], item[1].name),
            reverse=True,
        ):
            source = read_bytes(verified_source_path)
            if hashlib.sha256(source).hexdigest() != receipt.get("sha256"):
                continue
            frame = pd.read_parquet(BytesIO(source))
            if not set(symbols).issubset(_native_symbols(frame)):
                continue
            frame.attrs["stock_source_sha256"] = receipt["sha256"]
            if stock_authoring:
                request.setdefault("stock_source_cache_receipts", []).append(
                    {
                        "window": unit["window"],
                        "path": str(verified_source_path),
                        "sha256": receipt["sha256"],
                        "provider_parameters": parameters,
                        "retrieved_at_utc": receipt["retrieved_at_utc"],
                    }
                )
            return frame
    with _YFINANCE_DOWNLOAD_LOCK:
        frame = client.download(
            tickers=symbols,
            start=start,
            end=end,
            interval="1d",
            auto_adjust=parameters["auto_adjust"],
            actions=need_actions,
            threads=False,
            progress=False,
        )
    # The provider may return all-null columns for failed tickers. Do not let
    # a partial response suppress the existing bounded missing-symbol retry.
    if root is not None and set(symbols).issubset(_native_symbols(frame)):
        unique_id = __import__("uuid").uuid4().hex
        stage = root / (cache_key + "-" + unique_id + ".parquet")
        frame.to_parquet(io_path(stage))
        sha = hashlib.sha256(read_bytes(stage)).hexdigest()
        receipt = {
            "schema_version": "yfinance_source_cache.v1",
            "parameters": parameters,
            "relative_path": stage.name,
            "sha256": sha,
            "retrieved_at_utc": datetime.now(timezone.utc).isoformat(),
        }
        receipt_path = root / (cache_key + "-" + unique_id + ".json")
        tmp_receipt = root / (f".{receipt_path.name}.{unique_id}.tmp")
        try:
            with open(io_path(tmp_receipt), "w", encoding="utf-8") as stream:
                json.dump(receipt, stream, indent=2)
                stream.flush()
                os.fsync(stream.fileno())
            os.replace(io_path(tmp_receipt), io_path(receipt_path))
        except Exception:
            Path(io_path(tmp_receipt)).unlink(missing_ok=True)
            raise
        frame.attrs["stock_source_sha256"] = sha
        if stock_authoring:
            request.setdefault("stock_source_cache_receipts", []).append(
                {
                    "window": unit["window"],
                    "path": str(stage.resolve()),
                    "sha256": sha,
                    "provider_parameters": parameters,
                    "retrieved_at_utc": receipt["retrieved_at_utc"],
                }
            )
    return frame


class _CashEvidenceTee:
    """Bounded sidecar writer fed from the same accepted native OHLC rows."""

    def __init__(self, request: Mapping[str, Any], output_root: Path, ledger: Any):
        capability = request.get("cash_quantity_capability")
        terms_payload = request.get("instrument_terms")
        issued = request.get("cash_evidence_ownership_capability")
        if not isinstance(capability, Mapping) or not isinstance(terms_payload, list):
            raise MarketDataContractError(
                "cash_execution_evidence_terms_missing",
                "v3 yfinance tee requires explicit cash capability and instrument terms",
                provider=PROVIDER_ID,
            )
        bar_spec = request.get("bar_spec") or {}
        timing = request.get("timestamp_semantics") or {}
        allowed_timing_fields = {
            "timestamp_convention",
            "interval_boundary",
            "availability_policy",
            "external_execution_sequence_column",
            "bar_open_time_column",
            "bar_close_time_column",
            "available_time_column",
            "session_label_column",
        }
        if (
            bar_spec.get("unit") != "day"
            or bar_spec.get("step") != 1
            or not isinstance(timing, Mapping)
            or not set(timing).issubset(allowed_timing_fields)
            or any(
                timing.get(field) != value
                for field, value in {
                    "timestamp_convention": "bar_close",
                    "interval_boundary": "left_open_right_closed",
                    "availability_policy": "bar_close",
                }.items()
            )
        ):
            raise MarketDataContractError(
                "cash_execution_evidence_timing_invalid",
                "yfinance cash v3 tee currently requires daily bar-close availability",
                provider=PROVIDER_ID,
            )
        if not isinstance(issued, Mapping):
            raise MarketDataContractError(
                "cash_execution_evidence_ownership_invalid",
                "yfinance cash v3 tee requires allocator-issued ownership",
                provider=PROVIDER_ID,
            )
        self.request = request
        self.ledger = ledger
        self.output_root = output_root
        self.capability = dict(issued)
        self.source_id = str(request.get("canonical_source_id") or "")
        self.connector_id = str(request.get("connector_id") or "")
        if not self.source_id or not self.connector_id:
            raise MarketDataContractError(
                "cash_execution_evidence_identity_missing",
                "yfinance cash v3 tee requires explicit stream and connector identity",
                provider=PROVIDER_ID,
            )
        try:
            self.terms = [
                CashInstrumentTerms(
                    symbol=str(item.get("symbol") or ""),
                    instrument_id=str(item.get("instrument_id") or ""),
                    settlement_currency=str(item.get("settlement_currency") or ""),
                    price_scale=int(capability["price_scale"]),
                    price_increment=int(capability["price_increment"]),
                    quantity_scale=int(capability["quantity_scale"]),
                    quantity_increment=int(capability["quantity_increment"]),
                    money_scale=int(capability["money_scale"]),
                    money_increment=int(capability["money_increment"]),
                    price_basis=str(capability.get("price_basis") or ""),
                    corporate_action_status=str(
                        item.get("corporate_action_status") or ""
                    ),
                    raw_price_source_identity=str(
                        (capability.get("raw_price_source") or {}).get(
                            "source_identity"
                        )
                        or ""
                    ),
                    capacity_source_identity=str(
                        (capability.get("raw_price_source") or {}).get(
                            "source_identity"
                        )
                        or ""
                    ),
                    currency_source_identity=str(
                        (capability.get("settlement_currency_source") or {}).get(
                            "source_identity"
                        )
                        or ""
                    ),
                )
                for item in terms_payload
                if isinstance(item, Mapping)
            ]
        except (KeyError, TypeError, ValueError) as exc:
            raise MarketDataContractError(
                "cash_execution_evidence_terms_invalid",
                f"yfinance cash v3 terms are invalid: {exc}",
                provider=PROVIDER_ID,
            ) from exc
        if len(self.terms) != len(terms_payload) or {
            term.symbol for term in self.terms
        } != set(map(str, request.get("symbols") or [])):
            raise MarketDataContractError(
                "cash_execution_evidence_terms_invalid",
                "yfinance cash v3 terms must cover requested symbols exactly",
                provider=PROVIDER_ID,
            )
        if (
            capability.get("schema_version")
            not in {
                "cash_quantity_execution.v3",
                "cash_quantity_execution.v4",
                "cash_quantity_execution.v5",
            }
            or capability.get("price_basis") != "raw_tradable"
            or (
                request.get("price_basis") != "raw"
                and not isinstance(capability.get("stock_price_basis_policy"), Mapping)
            )
            or (capability.get("raw_price_source") or {}).get("basis") != "raw_tradable"
            or (capability.get("raw_price_source") or {}).get("corporate_action_policy")
            != "reject_if_unresolved"
            or (capability.get("capacity_policy") or {}).get("kind")
            != "prior_completed_bar"
            or (capability.get("capacity_policy") or {}).get("quantity_field")
            != "volume"
        ):
            raise MarketDataContractError(
                "cash_execution_evidence_capability_invalid",
                "yfinance cash v3 tee requires raw tradable prices and prior-bar volume",
                provider=PROVIDER_ID,
            )
        self.sessions = {
            item["session_label"]: item for item in _transport_session_windows(request)
        }
        self.previous: dict[str, dict[str, Any]] = {}
        self.path = output_root / "cash_execution_evidence.parquet"
        output_root.mkdir(parents=True, exist_ok=True)
        if self.path.exists():
            raise MarketDataContractError(
                "cash_execution_evidence_output_exists",
                "allocator-issued cash evidence output path already exists",
                provider=PROVIDER_ID,
            )
        self.schema = pa.schema(
            [
                pa.field(
                    name,
                    pa.string()
                    if kind == "utf8"
                    else pa.int64()
                    if kind == "int64"
                    else pa.timestamp("ns", tz="UTC"),
                    nullable=False,
                )
                for name, kind in _CASH_EVIDENCE_V3_SCHEMA
            ]
        )
        self.handle = self.path.open("xb")
        self.writer = pq.ParquetWriter(self.handle, self.schema, compression="zstd")
        self.rows = 0
        self.closed = False

    def append(self, bars: list[dict[str, Any]]) -> None:
        if not bars:
            return
        canonical: list[dict[str, Any]] = []
        for item in bars:
            label = str(item["native_event_key"])
            session = self.sessions.get(label)
            if session is None:
                raise MarketDataContractError(
                    "cash_execution_evidence_session_missing",
                    "yfinance native bar has no official session window",
                    provider=PROVIDER_ID,
                    details={"session_label": label},
                )
            close_at = pd.Timestamp(session["close_timestamp"])
            canonical.append(
                {
                    "source_row_id": f"{item['source_unit_id']}:{item['native_row_ordinal']}",
                    "execution_stream_id": self.source_id,
                    "symbol": str(item["symbol"]),
                    "session_label": label,
                    "event_timestamp": close_at,
                    "available_timestamp": close_at,
                    "bar_open_timestamp": pd.Timestamp(session["open_timestamp"]),
                    "open": item["open"],
                    "close": item["close"],
                    "volume": item["volume"],
                }
            )
        parent_frame = pd.DataFrame(canonical)
        capacity_frame = pd.DataFrame([*self.previous.values(), *canonical])
        try:
            evidence = materialize_cash_execution_evidence_v3(
                parent_frame,
                self.terms,
                capacity_bars=capacity_frame,
                defer_native_share_units=(
                    self.request.get("cash_quantity_capability") or {}
                )
                .get("stock_price_basis_policy", {})
                .get("execution_transform")
                == "restore_historical_share_units",
            )
            evidence = evidence.loc[:, [field.name for field in self.schema]]
            evidence["event_timestamp"] = pd.to_datetime(
                evidence["event_timestamp"], utc=True
            )
            evidence["available_timestamp"] = pd.to_datetime(
                evidence["available_timestamp"], utc=True
            )
            evidence["capacity_completed_at"] = pd.to_datetime(
                evidence["capacity_completed_at"], utc=True
            )
            table = pa.Table.from_pandas(
                evidence, schema=self.schema, preserve_index=False
            )
            estimated = max(1, table.nbytes)
            reservation = self.ledger.reserve("cash_evidence_batch", estimated)
            try:
                self.writer.write_table(table, row_group_size=PRODUCTION_BATCH_ROWS)
            finally:
                self.ledger.release(reservation)
        except (TypeError, ValueError, OverflowError) as exc:
            raise MarketDataContractError(
                "cash_execution_evidence_materialization_failed",
                f"yfinance cash v3 evidence does not match canonical OHLC: {exc}",
                provider=PROVIDER_ID,
            ) from exc
        self.rows += len(evidence)
        for row in canonical:
            self.previous[row["symbol"]] = row

    def finish(self) -> dict[str, Any]:
        if self.rows <= 0:
            raise MarketDataContractError(
                "cash_execution_evidence_empty",
                "yfinance cash v3 tee produced no evidence rows",
                provider=PROVIDER_ID,
            )
        self.writer.close()
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()
        self.closed = True
        digest = hashlib.sha256()
        with self.path.open("rb") as handle:
            for block in iter(lambda: handle.read(1024 * 1024), b""):
                digest.update(block)
        return {
            "evidence_schema_version": "cash_execution_evidence.v3",
            "artifact_root": str(self.output_root.resolve()),
            "artifact_relative_path": self.path.name,
            "content_hash": digest.hexdigest(),
            "capability": {
                **self.capability,
                "schema_version": "loader_artifact_capability.v1",
                "artifact_relative_path": self.path.name,
                "expected_hash": digest.hexdigest(),
            },
            "connector_id": self.connector_id,
            "source_identity": {
                "kind": "cash_execution_evidence",
                "id": self.source_id,
            },
            "session_windows": _transport_session_windows(self.request),
            "calendar_rules_version": "runtime-v1",
            "row_count": self.rows,
        }

    def abort(self) -> None:
        if self.closed:
            return
        try:
            self.writer.close()
        finally:
            self.handle.close()
            self.closed = True


_CASH_EVIDENCE_V3_SCHEMA = (
    ("source_row_id", "utf8"),
    ("stream_id", "utf8"),
    ("symbol", "utf8"),
    ("instrument_id", "utf8"),
    ("event_timestamp", "timestamp"),
    ("available_timestamp", "timestamp"),
    ("session_label", "utf8"),
    ("open_price_atoms", "utf8"),
    ("close_price_atoms", "utf8"),
    ("open_source_f64_bits", "utf8"),
    ("close_source_f64_bits", "utf8"),
    ("open_source_precision", "utf8"),
    ("close_source_precision", "utf8"),
    ("open_normalization_method", "utf8"),
    ("close_normalization_method", "utf8"),
    ("price_scale", "int64"),
    ("price_increment", "int64"),
    ("raw_price_source_identity", "utf8"),
    ("price_basis", "utf8"),
    ("corporate_action_status", "utf8"),
    ("capacity_atoms", "utf8"),
    ("quantity_scale", "int64"),
    ("quantity_increment", "int64"),
    ("capacity_completed_at", "timestamp"),
    ("capacity_source_row_id", "utf8"),
    ("capacity_source_identity", "utf8"),
    ("settlement_currency", "utf8"),
    ("currency_source_identity", "utf8"),
    ("money_scale", "int64"),
    ("money_increment", "int64"),
)


def _optional_stock_value(frame, name, symbol, key):
    if name not in frame.columns and not (
        isinstance(frame.columns, pd.MultiIndex)
        and name in frame.columns.get_level_values(0)
    ):
        return None
    value = _series(frame, name, symbol).loc[key]
    return None if pd.isna(value) else float(value)


class _StockBasisActionTee:
    """Preserve accepted provider fields only; no decision/account calculation."""

    def __init__(self, request, output_root, ledger):
        self.request, self.output_root, self.ledger = (
            request,
            output_root.resolve(),
            ledger,
        )
        self.policy = request["cash_quantity_capability"]["stock_price_basis_policy"]
        self.authoring = self.policy.get("schema_version") in {
            "stock_price_basis_authoring.v1",
            "stock_price_basis_authoring.v2",
        }
        if (
            self.policy.get("schema_version")
            in {
                "stock_price_basis_authoring.v1",
                "stock_price_basis_authoring.v2",
                "stock_price_basis_policy.v2",
                "stock_price_basis_policy.v3",
            }
            and self.policy.get("provider_quote_basis") != "provider_split_adjusted"
        ):
            raise ValueError(
                "yfinance_provider_quote_basis_requires_provider_split_adjusted"
            )

        self.retrieved_at_utc = datetime.now(timezone.utc).isoformat()
        self.basis_asof = (
            self.retrieved_at_utc if self.authoring else self.policy["basis_asof"]
        )
        request["stock_retrieval_asof_date"] = self.retrieved_at_utc[:10]
        self.capability = request["stock_basis_ownership_capability"]
        self.output_root.mkdir(parents=True, exist_ok=True)
        self.path = self.output_root / "stock_basis_action_evidence.v2.parquet"
        self.rows = 0
        self.writer = None

    def append(self, bars, *, scope="execution_parent", source_sha=""):
        records = []
        for row in bars:
            action = row["stock_basis_action"]
            records.append(
                {
                    "source_row_id": f"{row['source_unit_id']}:{row['native_row_ordinal']}",
                    "symbol": row["symbol"],
                    "session_label": str(row["native_event_key"]),
                    "evidence_scope": scope,
                    "source_basis": self.policy["provider_quote_basis"],
                    "quote_open": float(row["open"]),
                    "quote_high": float(row["high"]),
                    "quote_low": float(row["low"]),
                    "quote_close": float(row["close"]),
                    "quote_volume": float(row["volume"]),
                    **action,
                    "basis_asof": self.basis_asof,
                    "source_input_sha256": source_sha
                    or action.get("source_input_sha256", ""),
                }
            )
        if not records:
            return
        schema = pa.schema(
            [
                pa.field(name, pa.string(), nullable=False)
                for name in [
                    "source_row_id",
                    "symbol",
                    "session_label",
                    "evidence_scope",
                    "source_basis",
                ]
            ]
            + [
                pa.field(
                    name,
                    pa.float64(),
                    nullable=name in {"adj_close", "dividends", "stock_splits"},
                )
                for name in [
                    "quote_open",
                    "quote_high",
                    "quote_low",
                    "quote_close",
                    "quote_volume",
                    "adj_close",
                    "dividends",
                    "stock_splits",
                ]
            ]
            + [
                pa.field(name, pa.string(), nullable=False)
                for name in ["basis_asof", "source_input_sha256"]
            ]
        )
        table = pa.Table.from_pylist(records, schema=schema)
        reservation = self.ledger.reserve(
            "stock_basis_action_source", max(1, table.nbytes)
        )
        try:
            if self.writer is None:
                self.writer = pq.ParquetWriter(
                    self.path, table.schema, compression="zstd"
                )
            self.writer.write_table(table, row_group_size=PRODUCTION_BATCH_ROWS)
        finally:
            self.ledger.release(reservation)
        self.rows += len(records)

    def finish(self):
        if self.authoring:
            tail_unit = {
                "window": {
                    "start": self.request["window"]["end_exclusive"],
                    "end_exclusive": self.retrieved_at_utc,
                },
                "symbols": self.request["symbols"],
            }
            if pd.to_datetime(tail_unit["window"]["start"], utc=True) >= pd.to_datetime(
                tail_unit["window"]["end_exclusive"], utc=True
            ):
                raise ValueError(
                    "stock basis tail requires financial end before retrieval time"
                )
            _download(
                self.client, self.request, tail_unit, list(self.request["symbols"])
            )
            receipt = self.request["stock_source_cache_receipts"].pop()
            tail = {
                "path": receipt["path"],
                "sha256": receipt["sha256"],
                "window": tail_unit["window"],
                "retrieved_at_utc": receipt["retrieved_at_utc"],
                "provider_parameters": receipt["provider_parameters"],
            }
            self.bound_policy = {
                "schema_version": "stock_price_basis_policy.v3"
                if self.policy["schema_version"] == "stock_price_basis_authoring.v2"
                else "stock_price_basis_policy.v2",
                **{
                    key: self.policy[key]
                    for key in (
                        "provider_quote_basis",
                        "decision_basis",
                        "execution_transform",
                        "source_unit_policy",
                        "derived_price_normalization",
                    )
                    if key in self.policy
                },
                "basis_asof": self.basis_asof,
                "source_cache_units": list(self.request["stock_source_cache_receipts"]),
                "basis_tail": tail,
            }
        else:
            tail = self.policy["basis_tail"]
        cache_root = (
            Path(self.request["provider_source_cache_root"])
            if self.request.get("provider_source_cache_root")
            else None
        )
        path = assert_no_symlink_ancestry(
            tail["path"],
            root=cache_root,
            error_message="stock basis tail accepted source identity differs",
        )
        if hashlib.sha256(path.read_bytes()).hexdigest() != tail["sha256"]:
            raise ValueError("stock basis tail accepted source identity differs")
        frame = pd.read_parquet(path)
        bars = []
        for symbol in self.request["symbols"]:
            for ordinal, key in enumerate(frame.index):
                bars.append(
                    {
                        "source_unit_id": "stock-basis-tail:"
                        + tail["sha256"]
                        + ":"
                        + symbol,
                        "native_row_ordinal": ordinal + 1,
                        "symbol": symbol,
                        "native_event_key": pd.Timestamp(key).strftime("%Y-%m-%d"),
                        **{
                            field.lower(): float(_series(frame, field, symbol).loc[key])
                            for field in ("Open", "High", "Low", "Close", "Volume")
                        },
                        "stock_basis_action": {
                            "adj_close": _optional_stock_value(
                                frame, "Adj Close", symbol, key
                            ),
                            "dividends": _optional_stock_value(
                                frame, "Dividends", symbol, key
                            ),
                            "stock_splits": _optional_stock_value(
                                frame, "Stock Splits", symbol, key
                            ),
                        },
                    }
                )
        self.append(bars, scope="basis_tail", source_sha=tail["sha256"])
        if self.writer is None:
            raise ValueError("stock source evidence is empty")
        self.writer.close()
        digest = hashlib.sha256(self.path.read_bytes()).hexdigest()
        return {
            "feature_spec": {
                "stock_price_basis_policy": self.bound_policy
                if self.authoring
                else self.policy
            },
            **(
                {"stock_price_basis_policy_binding": self.bound_policy}
                if self.authoring
                else {}
            ),
            "evidence_schema_version": "stock_basis_action_evidence.v2",
            "artifact_root": str(self.output_root),
            "artifact_relative_path": self.path.name,
            "content_hash": digest,
            "row_count": self.rows,
            "capability": {
                **self.capability,
                "schema_version": "loader_artifact_capability.v1",
                "artifact_relative_path": self.path.name,
                "expected_hash": digest,
            },
            "connector_id": str(self.request["connector_id"]),
            "source_identity": {
                "kind": "stock_basis_action_evidence.v2",
                "id": str(self.request["canonical_source_id"]),
            },
            "session_windows": _transport_session_windows(self.request),
            "calendar_rules_version": "runtime-v1",
        }


def produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    client: Any,
    cancellation_check: Callable[[], bool],
    live_byte_ledger: Any | None = None,
    output_root: Path | str | None = None,
) -> dict[str, Any]:
    ledger = live_byte_ledger or PythonLiveByteLedger()
    session: TransportSession | None = None
    attempts: list[dict[str, Any]] = []
    max_rows = 0
    max_bytes = 0
    source_ordinal = 0
    cash_tee: _CashEvidenceTee | None = None
    stock_tee: _StockBasisActionTee | None = None
    v3_cash = isinstance(request.get("cash_quantity_capability"), Mapping) and request[
        "cash_quantity_capability"
    ].get("schema_version") in {
        "cash_quantity_execution.v3",
        "cash_quantity_execution.v4",
        "cash_quantity_execution.v5",
    }
    try:
        if v3_cash:
            if output_root is None:
                raise MarketDataContractError(
                    "cash_execution_evidence_output_missing",
                    "yfinance cash v3 tee requires an allocator-owned output root",
                    provider=PROVIDER_ID,
                )
            cash_root = request.get("cash_evidence_output_root") or output_root
            if cash_root is None:
                raise MarketDataContractError(
                    "cash_execution_evidence_output_missing",
                    "yfinance cash v3 tee requires an allocator-owned output root",
                    provider=PROVIDER_ID,
                )
            cash_tee = _CashEvidenceTee(request, Path(str(cash_root)), ledger)
            if isinstance(
                request["cash_quantity_capability"].get("stock_price_basis_policy"),
                Mapping,
            ):
                stock_tee = _StockBasisActionTee(
                    request, Path(request["stock_basis_output_root"]), ledger
                )
                stock_tee.client = client
        for unit in plan_safe_request_units(request):
            if cancellation_check():
                raise MarketDataContractError(
                    "python_connector_canceled",
                    "Connector request canceled",
                    provider=PROVIDER_ID,
                )
            requested = list(unit["symbols"])
            response = _download(client, request, unit, requested)
            returned = [
                symbol for symbol in requested if symbol in _native_symbols(response)
            ]
            native_rows, native_bytes = _frame_native_size(response, len(returned))
            _enforce_native_cap(native_rows, native_bytes)
            max_rows, max_bytes = (
                max(max_rows, native_rows),
                max(max_bytes, native_bytes),
            )
            missing = [symbol for symbol in requested if symbol not in returned]
            attempts.append(
                _attempt(
                    request,
                    unit,
                    requested,
                    "initial",
                    "partial" if missing else "success",
                    len(attempts) + 1,
                )
            )
            responses: list[tuple[pd.DataFrame, list[str], int, int]] = [
                (response, returned, native_rows, native_bytes)
            ]
            if missing:
                retry = _download(client, request, unit, missing)
                retry_returned = [
                    symbol for symbol in missing if symbol in _native_symbols(retry)
                ]
                retry_rows, retry_bytes = _frame_native_size(retry, len(retry_returned))
                _enforce_native_cap(retry_rows, retry_bytes)
                max_rows, max_bytes = (
                    max(max_rows, retry_rows),
                    max(max_bytes, retry_bytes),
                )
                attempts.append(
                    _attempt(
                        request,
                        unit,
                        missing,
                        "partial_missing_symbols",
                        "success" if len(retry_returned) == len(missing) else "partial",
                        len(attempts) + 1,
                    )
                )
                responses.append((retry, retry_returned, retry_rows, retry_bytes))
                still_missing = [
                    symbol for symbol in missing if symbol not in retry_returned
                ]
                if still_missing:
                    raise MarketDataContractError(
                        "yfinance_missing_symbols",
                        "yfinance response omitted requested symbols",
                        provider=PROVIDER_ID,
                        details={"symbols": still_missing},
                    )
            for native_frame, symbols, response_rows, response_bytes in responses:
                if not symbols:
                    continue
                native_reservation = ledger.reserve(
                    "native_response", max(1, response_bytes)
                )
                extracted_reservation = ledger.reserve(
                    "extracted_values", max(1, response_rows * 96)
                )
                builder_reservation = ledger.reserve(
                    "arrow_builder", max(1, response_rows * 64)
                )
                try:
                    source_ordinal += 1
                    unit_id = f"{','.join(symbols)}:{unit['window']['start']}:{unit['window']['end_exclusive']}"
                    rows = _rows_from_frame(
                        native_frame,
                        symbols=symbols,
                        request=request,
                        source_unit_id=unit_id,
                        source_unit_ordinal=source_ordinal,
                        source_window_end=unit["window"]["end_exclusive"],
                    )
                    if session is None:
                        session = TransportSession(
                            request,
                            scratch_root=scratch_root,
                            live_byte_ledger=ledger,
                            builder_factory=_new_arrow_builder,
                            writer_factory=_new_ipc_writer,
                        )
                    for offset in range(0, len(rows), PRODUCTION_BATCH_ROWS):
                        row_batch = rows[offset : offset + PRODUCTION_BATCH_ROWS]
                        if cash_tee is not None:
                            cash_tee.append(row_batch)
                        if stock_tee is not None:
                            stock_tee.append(row_batch)
                        session.append_batch(
                            [
                                {
                                    key: value
                                    for key, value in row.items()
                                    if key != "stock_basis_action"
                                }
                                for row in row_batch
                            ],
                            source_units=[
                                {
                                    "source_unit_id": unit_id,
                                    "source_unit_ordinal": source_ordinal,
                                }
                            ],
                        )
                finally:
                    ledger.release(builder_reservation)
                    ledger.release(extracted_reservation)
                    ledger.release(native_reservation)
        if session is None:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "yfinance returned no rows",
                provider=PROVIDER_ID,
            )
        result = session.finish(
            attempts=attempts, max_native_rows=max_rows, max_native_bytes=max_bytes
        )
        if cash_tee is not None:
            result["cash_execution_evidence_artifact"] = cash_tee.finish()
        if stock_tee is not None:
            result["stock_basis_action_evidence_artifact"] = stock_tee.finish()
        return result
    except Exception:
        if cash_tee is not None:
            cash_tee.abort()
        if session is not None:
            session.abort()
        raise
    finally:
        close = getattr(client, "close", None)
        if callable(close):
            close()


def map_native_error(error: Any) -> None:
    raise MarketDataContractError(
        "yfinance_provider_timeout",
        str(getattr(error, "message", error)),
        provider=PROVIDER_ID,
        details={"connector_id": CONNECTOR_ID},
    )


def run_ingress(request: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
    import yfinance as client

    class Adapter:
        @staticmethod
        def produce_transport(
            payload: Mapping[str, Any], **producer_kwargs: Any
        ) -> dict[str, Any]:
            return produce_transport(payload, client=client, **producer_kwargs)

    return run_python_arrow_ingress(request, adapter=Adapter(), **kwargs)
