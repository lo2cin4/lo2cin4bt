"""Read-only bounded XLSX iterator for Rust-certified Arrow ingress."""

from __future__ import annotations

import math
from pathlib import Path
from typing import Any, Callable, Mapping

import openpyxl  # type: ignore[import-untyped]
import xlrd  # type: ignore[import-untyped]

from dataloader.connectors.arrow_ingress import (
    PRODUCTION_BATCH_ROWS,
    PRODUCTION_MAX_LIVE_BYTES,
    PythonLiveByteLedger,
    TransportSession,
    new_arrow_builder,
    new_ipc_writer,
    run_python_arrow_ingress,
)
from runtime_contracts.provider_authority import MarketDataContractError


PROVIDER_ID = "xlsx"
CONNECTOR_ID = "xlsx_python_v1"
MAX_NATIVE_RESPONSE_BYTES = PRODUCTION_MAX_LIVE_BYTES
MAX_NATIVE_CELL_BYTES = 1024 * 1024
MAX_XLS_SOURCE_BYTES = 1024 * 1024
XLS_PARSER_MEMORY_MULTIPLIER = 48


def _new_arrow_builder(*args: Any, **kwargs: Any) -> Any:
    return new_arrow_builder(*args, **kwargs)


def _new_ipc_writer(*args: Any, **kwargs: Any) -> Any:
    return new_ipc_writer(*args, **kwargs)


class _NativeByteLedger:
    def __init__(self) -> None:
        self.limit_bytes = MAX_NATIVE_RESPONSE_BYTES
        self.observed_bytes = 0

    def account_cell(self, value: object) -> int:
        self.observed_bytes += len(str(value).encode("utf-8"))
        return self.observed_bytes


def _account_cell(value: object, ledger: Any) -> int:
    cell_bytes = len(str(value).encode("utf-8"))
    if cell_bytes > MAX_NATIVE_CELL_BYTES:
        raise MarketDataContractError(
            "xlsx_native_cell_limit_exceeded",
            "XLSX cell exceeds the fixed native cell limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": cell_bytes,
                "limit_bytes": MAX_NATIVE_CELL_BYTES,
            },
        )
    observed = int(ledger.account_cell(value))
    if observed > int(ledger.limit_bytes):
        raise MarketDataContractError(
            "python_connector_native_byte_limit_exceeded",
            "XLSX response exceeds the fixed native byte limit",
            provider=PROVIDER_ID,
            details={
                "observed_bytes": observed,
                "limit_bytes": int(ledger.limit_bytes),
            },
        )
    return observed


def _iter_xls_rows(sheet: Any, *, datemode: int) -> Any:
    for native_row in sheet.get_rows():
        values: list[Any] = []
        for cell in native_row:
            if cell.ctype == xlrd.XL_CELL_DATE:
                values.append(xlrd.xldate_as_datetime(cell.value, datemode))
            elif cell.ctype in {xlrd.XL_CELL_EMPTY, xlrd.XL_CELL_BLANK}:
                values.append(None)
            else:
                values.append(cell.value)
        yield tuple(values)


def _cell_at(
    values: tuple[Any, ...],
    pos: int,
    *,
    code: str,
    message: str,
    details: dict[str, Any],
) -> Any:
    if pos < 0 or pos >= len(values):
        raise MarketDataContractError(
            code,
            message,
            provider=PROVIDER_ID,
            details=details,
        )
    return values[pos]


def _finite_float_cell(
    values: tuple[Any, ...],
    pos: int,
    *,
    code: str,
    message: str,
    details: dict[str, Any],
) -> float:
    raw = _cell_at(values, pos, code=code, message=message, details=details)
    if isinstance(raw, bool):
        raise MarketDataContractError(
            code,
            message,
            provider=PROVIDER_ID,
            details=details,
        )
    try:
        parsed = float(raw)
    except (TypeError, ValueError) as exc:
        raise MarketDataContractError(
            code,
            message,
            provider=PROVIDER_ID,
            details=details,
        ) from exc
    if not math.isfinite(parsed):
        raise MarketDataContractError(
            code,
            message,
            provider=PROVIDER_ID,
            details=details,
        )
    return parsed


def _transport_rows(
    data_rows: list[tuple[Any, ...]],
    *,
    header: tuple[Any, ...],
    request: Mapping[str, Any],
) -> list[dict[str, Any]]:
    names = [str(value) for value in header]
    availability = request.get("availability_assumption") or {}
    if request["stream_role"] == "reference" and availability.get("model") == (
        "explicit_column"
    ):
        options = request.get("provider_options") or {}
        columns = {
            "event": str(options.get("event_time_column") or ""),
            "available": str(options.get("available_time_column") or ""),
            "value": str(options.get("value_column") or ""),
        }
        missing = [column for column in columns.values() if column not in names]
        if missing:
            raise MarketDataContractError(
                "xlsx_reference_columns_required",
                "Spreadsheet reference data is missing a declared time or value column",
                provider=PROVIDER_ID,
                details={"missing_columns": missing},
            )
        positions = {key: names.index(column) for key, column in columns.items()}
        symbol = str(request["symbols"][0])
        unit_id = (
            f"xlsx:{request['provider_options']['path']}:"
            f"{request['provider_options']['sheet']}"
        )
        explicit_output: list[dict[str, Any]] = []
        for native_ordinal, values in enumerate(data_rows, start=1):
            row_details = {"row": native_ordinal}
            event_cell = _cell_at(
                values,
                positions["event"],
                code="xlsx_reference_value_invalid",
                message="Spreadsheet reference row is missing event timestamp",
                details=row_details,
            )
            available_cell = _cell_at(
                values,
                positions["available"],
                code="xlsx_reference_value_invalid",
                message="Spreadsheet reference row is missing available timestamp",
                details=row_details,
            )
            value = _finite_float_cell(
                values,
                positions["value"],
                code="xlsx_reference_value_invalid",
                message="Spreadsheet reference values must be finite numbers",
                details=row_details,
            )
            explicit_output.append(
                {
                    "source_unit_id": unit_id,
                    "source_unit_ordinal": 1,
                    "feature_id": str(request["feature_id"]),
                    "symbol": symbol,
                    "native_event_key": str(event_cell),
                    "native_available_key": str(available_cell),
                    "value": value,
                    "availability_evidence": "explicit_available_time",
                    "native_row_ordinal": native_ordinal,
                }
            )
        return explicit_output
    if (
        request["stream_role"] == "execution"
        and request.get("execution_contract") == "canonical_ohlcv_v1"
    ):
        required = ("Time", "Symbol", "Open", "High", "Low", "Close", "Volume")
        missing_columns = [column for column in required if column not in names]
        if missing_columns:
            raise MarketDataContractError(
                "xlsx_execution_ohlcv_columns_required",
                "Target XLSX execution sheets must provide Time, Symbol and OHLCV columns",
                provider=PROVIDER_ID,
                details={"missing_columns": missing_columns},
            )
        positions = {column: names.index(column) for column in required}
        requested_map: dict[str, str] = {}
        for raw_symbol in request["symbols"]:
            canonical = str(raw_symbol)
            requested_map.setdefault(canonical.strip().upper(), canonical)
        target_output: list[dict[str, Any]] = []
        unit_id = f"xlsx:{request['provider_options']['path']}:{request['provider_options']['sheet']}"
        for native_ordinal, values in enumerate(data_rows, start=1):
            sym_pos = positions["Symbol"]
            if sym_pos >= len(values) or values[sym_pos] is None:
                continue
            normalized_symbol = str(values[sym_pos]).strip().upper()
            if normalized_symbol not in requested_map:
                continue
            canonical_symbol = requested_map[normalized_symbol]
            row_details = {"symbol": canonical_symbol, "row": native_ordinal}
            time_cell = _cell_at(
                values,
                positions["Time"],
                code="xlsx_execution_ohlcv_value_invalid",
                message="Target XLSX execution row is missing Time value",
                details=row_details,
            )
            ohlcv = {
                field.lower(): _finite_float_cell(
                    values,
                    positions[field],
                    code="xlsx_execution_ohlcv_value_invalid",
                    message="Target XLSX execution OHLCV values must be finite numbers",
                    details=row_details,
                )
                for field in ("Open", "High", "Low", "Close", "Volume")
            }
            target_output.append(
                {
                    "source_unit_id": unit_id,
                    "source_unit_ordinal": 1,
                    "symbol": canonical_symbol,
                    "native_event_key": str(time_cell),
                    **ohlcv,
                    "native_row_ordinal": native_ordinal,
                }
            )
        if not target_output:
            raise MarketDataContractError(
                "xlsx_execution_symbols_empty",
                "Target XLSX execution sheet has no requested symbols",
                provider=PROVIDER_ID,
                details={"symbols": sorted(requested_map.values())},
            )
        return target_output
    time_column = 0
    requested = [str(symbol) for symbol in request["symbols"]]
    upper_name_positions: dict[str, int] = {}
    for idx, name in enumerate(names):
        upper_name_positions.setdefault(name.strip().upper(), idx)
    column_by_symbol: dict[str, int] = {}
    for symbol in requested:
        if symbol in names:
            column_by_symbol[symbol] = names.index(symbol)
        else:
            key = symbol.strip().upper()
            if key in upper_name_positions:
                column_by_symbol[symbol] = upper_name_positions[key]
    missing = [symbol for symbol in requested if symbol not in column_by_symbol]
    if missing:
        raise MarketDataContractError(
            "xlsx_missing_symbols",
            "XLSX worksheet is missing requested symbol columns",
            provider=PROVIDER_ID,
            details={"symbols": missing},
        )
    output: list[dict[str, Any]] = []
    native_ordinal = 0
    unit_id = f"xlsx:{request['provider_options']['path']}:{request['provider_options']['sheet']}"
    for row_index, values in enumerate(data_rows, start=1):
        event_cell = _cell_at(
            values,
            time_column,
            code="xlsx_value_invalid",
            message="XLSX row is missing timestamp cell",
            details={"row": row_index},
        )
        event_key = str(event_cell)
        for symbol in requested:
            native_ordinal += 1
            value = _finite_float_cell(
                values,
                column_by_symbol[symbol],
                code="xlsx_value_invalid",
                message="XLSX cell value must be a finite number",
                details={"symbol": symbol, "row": row_index},
            )
            if request["stream_role"] == "reference":
                output.append(
                    {
                        "source_unit_id": unit_id,
                        "source_unit_ordinal": 1,
                        "feature_id": str(request["feature_id"]),
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "value": value,
                        "availability_evidence": str(
                            request["availability_assumption"]["identity_component"]
                        ),
                        "native_row_ordinal": native_ordinal,
                    }
                )
            else:
                output.append(
                    {
                        "source_unit_id": unit_id,
                        "source_unit_ordinal": 1,
                        "symbol": symbol,
                        "native_event_key": event_key,
                        "open": value,
                        "high": value,
                        "low": value,
                        "close": value,
                        "volume": 0.0,
                        "native_row_ordinal": native_ordinal,
                    }
                )
    return output


def produce_transport(
    request: Mapping[str, Any],
    *,
    scratch_root: Path | str,
    cancellation_check: Callable[[], bool],
    native_byte_ledger: Any | None = None,
    live_byte_ledger: Any | None = None,
) -> dict[str, Any]:
    options = request.get("provider_options") or {}
    source_path = Path(str(options.get("path", "")))
    suffix = source_path.suffix.lower()
    if suffix not in {".xls", ".xlsx"}:
        raise MarketDataContractError(
            "xlsx_source_selector_invalid",
            "Spreadsheet connector requires an .xls or .xlsx source",
            provider=PROVIDER_ID,
            details={"connector_id": CONNECTOR_ID},
        )
    live_ledger = live_byte_ledger or PythonLiveByteLedger()
    source_size = 0
    parser_reservation: Any | None = None
    if suffix == ".xls":
        try:
            source_size = source_path.stat().st_size
        except OSError as exc:
            raise MarketDataContractError(
                "spreadsheet_source_missing",
                "Configured spreadsheet source cannot be opened",
                provider=PROVIDER_ID,
                details={"path": str(source_path), "connector_id": CONNECTOR_ID},
            ) from exc
        if source_size > MAX_XLS_SOURCE_BYTES:
            raise MarketDataContractError(
                "spreadsheet_native_file_limit_exceeded",
                "Legacy XLS source exceeds the fixed native file limit",
                provider=PROVIDER_ID,
                details={
                    "observed_bytes": source_size,
                    "limit_bytes": MAX_XLS_SOURCE_BYTES,
                },
            )
        parser_reservation = live_ledger.reserve(
            "native_parser", max(1, source_size * XLS_PARSER_MEMORY_MULTIPLIER)
        )
        try:
            workbook = xlrd.open_workbook(str(source_path), on_demand=True)
        except Exception as exc:
            live_ledger.release(parser_reservation)
            raise MarketDataContractError(
                "xls_parse_error",
                "Legacy XLS source could not be parsed",
                provider=PROVIDER_ID,
                details={"connector_id": CONNECTOR_ID},
            ) from exc
        sheet_names = workbook.sheet_names()
        datemode = int(workbook.datemode)
        endpoint_family = "xlrd.on_demand_rows"
    else:
        workbook = openpyxl.load_workbook(source_path, read_only=True, data_only=True)
        sheet_names = workbook.sheetnames
        datemode = 0
        endpoint_family = "openpyxl.read_only_iter_rows"
    session: TransportSession | None = None
    try:
        sheet_name = str(options.get("sheet") or "")
        if sheet_name not in sheet_names:
            raise MarketDataContractError(
                "xlsx_sheet_not_found",
                "Configured XLSX worksheet does not exist",
                provider=PROVIDER_ID,
                details={"sheet": sheet_name},
            )
        if suffix == ".xls":
            worksheet = workbook.sheet_by_name(sheet_name)
            iterator = iter(_iter_xls_rows(worksheet, datemode=datemode))
        else:
            worksheet = workbook[sheet_name]
            iterator = iter(worksheet.iter_rows(values_only=True))
        ledger = native_byte_ledger or _NativeByteLedger()
        if cancellation_check():
            raise MarketDataContractError(
                "python_connector_canceled",
                "Connector request canceled",
                provider=PROVIDER_ID,
            )
        try:
            header = tuple(next(iterator))
        except StopIteration as exc:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "XLSX worksheet is empty",
                provider=PROVIDER_ID,
            ) from exc
        observed_bytes = 0
        for value in header:
            observed_bytes = _account_cell(value, ledger)
        bounded_rows: list[tuple[Any, ...]] = []
        for values in iterator:
            if cancellation_check():
                raise MarketDataContractError(
                    "python_connector_canceled",
                    "Connector request canceled",
                    provider=PROVIDER_ID,
                )
            if len(bounded_rows) >= PRODUCTION_BATCH_ROWS:
                raise MarketDataContractError(
                    "python_connector_native_row_limit_exceeded",
                    "XLSX worksheet exceeds the fixed native row limit",
                    provider=PROVIDER_ID,
                    details={
                        "observed_rows": len(bounded_rows) + 1,
                        "limit_rows": PRODUCTION_BATCH_ROWS,
                    },
                )
            row = tuple(values)
            for value in row:
                observed_bytes = _account_cell(value, ledger)
            bounded_rows.append(row)
        if not bounded_rows:
            raise MarketDataContractError(
                "python_connector_empty_response",
                "XLSX worksheet has no data rows",
                provider=PROVIDER_ID,
            )
        native_reservation = live_ledger.reserve(
            "native_response", max(1, observed_bytes)
        )
        extracted_reservation = live_ledger.reserve(
            "extracted_values", max(1, len(bounded_rows) * 96)
        )
        builder_reservation = live_ledger.reserve(
            "arrow_builder", max(1, len(bounded_rows) * 64)
        )
        try:
            rows = _transport_rows(bounded_rows, header=header, request=request)
            session = TransportSession(
                request,
                scratch_root=scratch_root,
                live_byte_ledger=live_ledger,
                builder_factory=_new_arrow_builder,
                writer_factory=_new_ipc_writer,
            )
            unit_id = f"xlsx:{options['path']}:{sheet_name}"
            for offset in range(0, len(rows), PRODUCTION_BATCH_ROWS):
                session.append_batch(
                    rows[offset : offset + PRODUCTION_BATCH_ROWS],
                    source_units=[
                        {"source_unit_id": unit_id, "source_unit_ordinal": 1}
                    ],
                )
        finally:
            live_ledger.release(builder_reservation)
            live_ledger.release(extracted_reservation)
            live_ledger.release(native_reservation)
        attempts = [
            {
                "attempt_ordinal": 1,
                "connector_id": CONNECTOR_ID,
                "endpoint_family": endpoint_family,
                "window": request["window"],
                "symbols": list(request["symbols"]),
                "price_basis": request["price_basis"],
                "reason": "initial",
                "outcome": "success",
            }
        ]
        return session.finish(
            attempts=attempts,
            max_native_rows=len(bounded_rows),
            max_native_bytes=max(
                1, source_size if suffix == ".xls" else observed_bytes
            ),
        )
    except Exception:
        if session is not None:
            session.abort()
        raise
    finally:
        if suffix == ".xls":
            workbook.release_resources()
        else:
            workbook.close()
        if parser_reservation is not None:
            live_ledger.release(parser_reservation)


def run_ingress(request: Mapping[str, Any], **kwargs: Any) -> dict[str, Any]:
    return run_python_arrow_ingress(
        request, adapter=__import__(__name__, fromlist=["*"]), **kwargs
    )
