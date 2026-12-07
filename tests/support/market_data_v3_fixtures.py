"""Fail-closed MarketDataBundle v3 fixtures for execution-only tests."""

from __future__ import annotations

from collections.abc import Mapping
from pathlib import Path
import shutil
import tempfile
from typing import Any

import exchange_calendars as xcals  # type: ignore[import-untyped]
import pandas as pd
import pyarrow as pa  # type: ignore[import-untyped]
import pyarrow.parquet as pq  # type: ignore[import-untyped]

from dataloader.market_data_bundle import (
    MarketDataBundleV3,
    SessionWindow,
    seal_execution_ingress_as_v3,
)
from dataloader.market_data_loader import market_data_spec_from_requirements


_OHLCV_FIELDS = ("open", "high", "low", "close", "volume")
_SUPPORTED_EXECUTION_UNITS = {"day", "minute", "hour"}


def seal_execution_only_v3_bundle(
    *,
    market_data: Mapping[str, pd.DataFrame],
    engine_request: Mapping[str, Any],
    output_root: Path,
    connector_id: str = "test_fixture_arrow_v1",
) -> MarketDataBundleV3:
    """Seal wide OHLCV fixtures into the sole canonical long-form v3 path.

    This helper intentionally supports execution data only. Reference features,
    benchmarks, and arbitrary frame tables require their own formal v3 contract
    and are rejected instead of being dropped or treated as execution columns.
    """

    requirements = dict(engine_request.get("data_requirements") or {})
    if engine_request.get("schema_version") != "engine_request.v2":
        raise ValueError("execution-only v3 fixture requires engine_request.v2")
    if requirements.get("bundle_schema_version") != "market_data_bundle.v3":
        raise ValueError("execution-only v3 fixture requires market_data_bundle.v3")
    if requirements.get("external_features"):
        raise ValueError(
            "execution-only v3 fixture rejects declared external_features; "
            "use the formal v3 reference ingress contract"
        )
    benchmark = requirements.get("benchmark")
    if benchmark is not None:
        declared_symbols = {str(item) for item in requirements.get("symbols") or []}
        if (
            not isinstance(benchmark, Mapping)
            or str(benchmark.get("symbol") or "") not in declared_symbols
        ):
            raise ValueError(
                "execution-only v3 fixture rejects an external benchmark; "
                "use the formal v3 reference ingress contract"
            )

    supplied_fields = {str(name) for name in market_data}
    unknown_fields = sorted(supplied_fields - set(_OHLCV_FIELDS))
    if unknown_fields:
        raise ValueError(
            "execution-only v3 fixture rejects unknown market_data frames: "
            + ", ".join(unknown_fields)
        )
    if "close" not in market_data:
        raise ValueError("execution-only v3 fixture requires the close frame")

    binding = dict(
        dict(engine_request.get("strategy") or {}).get("stream_binding") or {}
    )
    spec_requirements = dict(requirements)
    # A benchmark that is exactly the execution symbol is descriptive metadata;
    # it does not require a second raw ingress table in this execution-only
    # fixture.  External benchmarks remain fail-closed above.
    spec_requirements.pop("benchmark", None)
    spec = market_data_spec_from_requirements(spec_requirements, binding)
    spec.pop("benchmark", None)
    execution = dict(spec.get("execution_stream") or {})
    session_model = dict(spec.get("session_model") or {})
    bar_spec = dict(execution.get("bar_spec") or {})
    timestamp_semantics = dict(execution.get("timestamp_semantics") or {})
    unit = str(bar_spec.get("unit") or "")
    step = bar_spec.get("step")
    if unit not in _SUPPORTED_EXECUTION_UNITS:
        raise ValueError(
            "execution-only v3 fixture supports day, minute, or hour execution bars"
        )
    if isinstance(step, bool) or not isinstance(step, int) or step <= 0:
        raise ValueError("execution-only v3 fixture requires a positive bar step")
    if timestamp_semantics.get("availability_policy") != "bar_close":
        raise ValueError(
            "execution-only v3 fixture requires bar_close availability; "
            "explicit available timestamps need a dedicated fixture contract"
        )

    symbols = [str(item) for item in requirements.get("symbols") or []]
    if not symbols or len(symbols) != len(set(symbols)):
        raise ValueError("execution-only v3 fixture requires unique declared symbols")
    frames = _normalized_ohlcv_frames(market_data, symbols=symbols)
    close = frames["close"]
    index = pd.DatetimeIndex(close.index, name="Time")

    timezone = str(session_model.get("timezone") or "")
    if not timezone:
        raise ValueError("execution-only v3 fixture requires a session timezone")
    convention = str(timestamp_semantics.get("timestamp_convention") or "")
    if convention not in {"bar_open", "bar_close"}:
        raise ValueError(
            "execution-only v3 fixture requires bar_open or bar_close timestamps"
        )
    if unit == "day":
        if index.tz is not None or not index.equals(index.normalize()):
            raise ValueError(
                "execution-only v3 fixture index spacing is incompatible "
                "with session_label bars"
            )
        labels = index.strftime("%Y-%m-%d")
        session_windows, session_bounds = _official_session_authority(
            labels=labels,
            session_model=session_model,
        )
        bar_opens = pd.DatetimeIndex(
            [session_bounds[str(label)][0] for label in labels]
        )
        bar_closes = pd.DatetimeIndex(
            [session_bounds[str(label)][1] for label in labels]
        )
    else:
        if index.tz is None:
            raise ValueError(
                "execution-only v3 fixture event_timestamp bars require "
                "timezone-aware row keys"
            )
        event_index = index.tz_convert("UTC")
        multiplier = 60 if unit == "hour" else 1
        duration = pd.Timedelta(minutes=step * multiplier)
        if convention == "bar_close":
            bar_closes = event_index
            bar_opens = event_index - duration
        else:
            bar_opens = event_index
            bar_closes = event_index + duration
        labels = bar_opens.tz_convert(timezone).strftime("%Y-%m-%d")
        session_windows, session_bounds = _official_session_authority(
            labels=labels,
            session_model=session_model,
        )
        for label, bar_open, bar_close in zip(labels, bar_opens, bar_closes):
            session_open, session_close = session_bounds[str(label)]
            if (
                bar_open < session_open
                or bar_close > session_close
                or bar_open >= bar_close
            ):
                raise ValueError(
                    "execution-only v3 fixture bar falls outside official "
                    f"{session_model.get('calendar_id')} session {label}"
                )

    if convention == "bar_close":
        event_times = bar_closes
    else:
        event_times = bar_opens
    available_times = bar_closes
    rows = _long_form_rows(
        frames=frames,
        symbols=symbols,
        execution_stream_id=str(execution.get("stream_id") or ""),
        labels=labels,
        event_times=event_times,
        available_times=available_times,
    )

    destination = Path(output_root).resolve()
    destination.mkdir(parents=True, exist_ok=True)
    ingress_root = Path(
        tempfile.mkdtemp(prefix=".execution-v3-fixture-", dir=destination)
    )
    try:
        ingress_path = ingress_root / "execution_rows.parquet"
        pq.write_table(
            pa.Table.from_pydict(rows, schema=_execution_rows_schema()),
            ingress_path,
        )
        return seal_execution_ingress_as_v3(
            ingress_path=ingress_path,
            session_windows=session_windows,
            spec=spec,
            provider_id=str(spec.get("provider") or ""),
            connector_id=connector_id,
            output_root=destination,
        )
    finally:
        shutil.rmtree(ingress_root, ignore_errors=True)


def _normalized_ohlcv_frames(
    market_data: Mapping[str, pd.DataFrame],
    *,
    symbols: list[str],
) -> dict[str, pd.DataFrame]:
    close = _normalized_frame(market_data["close"], name="close", symbols=symbols)
    expected_index = pd.DatetimeIndex(close.index)
    open_frame = _optional_frame(
        market_data,
        "open",
        default=close,
        symbols=symbols,
        expected_index=expected_index,
    )
    high_default = open_frame.where(open_frame >= close, close)
    low_default = open_frame.where(open_frame <= close, close)
    volume_default = pd.DataFrame(1.0, index=close.index, columns=symbols)
    return {
        "open": open_frame,
        "high": _optional_frame(
            market_data,
            "high",
            default=high_default,
            symbols=symbols,
            expected_index=expected_index,
        ),
        "low": _optional_frame(
            market_data,
            "low",
            default=low_default,
            symbols=symbols,
            expected_index=expected_index,
        ),
        "close": close,
        "volume": _optional_frame(
            market_data,
            "volume",
            default=volume_default,
            symbols=symbols,
            expected_index=expected_index,
        ),
    }


def _optional_frame(
    market_data: Mapping[str, pd.DataFrame],
    name: str,
    *,
    default: pd.DataFrame,
    symbols: list[str],
    expected_index: pd.DatetimeIndex,
) -> pd.DataFrame:
    if name not in market_data:
        return default.copy()
    frame = _normalized_frame(market_data[name], name=name, symbols=symbols)
    if not frame.index.equals(expected_index):
        raise ValueError(f"execution-only v3 fixture {name} index does not match close")
    return frame


def _normalized_frame(
    frame: pd.DataFrame,
    *,
    name: str,
    symbols: list[str],
) -> pd.DataFrame:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        raise ValueError(
            f"execution-only v3 fixture {name} must be a non-empty DataFrame"
        )
    normalized = frame.copy()
    normalized.columns = [str(column) for column in normalized.columns]
    if normalized.columns.duplicated().any() or set(normalized.columns) != set(symbols):
        raise ValueError(
            f"execution-only v3 fixture {name} symbols do not match EngineRequest"
        )
    index = pd.DatetimeIndex(
        pd.to_datetime(normalized.index, errors="raise"), name="Time"
    )
    if index.has_duplicates or not index.is_monotonic_increasing:
        raise ValueError(
            f"execution-only v3 fixture {name} row keys must be unique and ordered"
        )
    normalized.index = index
    return normalized.reindex(columns=symbols)


def _official_session_authority(
    *,
    labels: pd.Index,
    session_model: Mapping[str, Any],
) -> tuple[
    list[SessionWindow],
    dict[str, tuple[pd.Timestamp, pd.Timestamp]],
]:
    calendar_id = str(session_model.get("calendar_id") or "")
    session_scope = str(session_model.get("session_scope") or "")
    ordered_labels = list(dict.fromkeys(str(label) for label in labels))
    if not ordered_labels:
        raise ValueError("execution-only v3 fixture requires session labels")

    bounds: dict[str, tuple[pd.Timestamp, pd.Timestamp]] = {}
    if calendar_id == "CRYPTO_24_7":
        if session_scope != "24x7":
            raise ValueError(
                "CRYPTO_24_7 fixture authority requires session_scope 24x7"
            )
        for label in ordered_labels:
            opened = pd.Timestamp(label, tz="UTC")
            bounds[label] = (opened, opened + pd.DateOffset(days=1))
    else:
        if session_scope != "regular":
            raise ValueError(
                "exchange fixture authority requires regular session_scope"
            )
        first = pd.Timestamp(min(ordered_labels))
        last = pd.Timestamp(max(ordered_labels))
        try:
            calendar = xcals.get_calendar(
                calendar_id, start=first, end=max(last, first + pd.Timedelta(days=1)),
            )
        except Exception as exc:
            raise ValueError(
                f"execution-only v3 fixture cannot resolve the official calendar: {calendar_id}"
            ) from exc
        sessions = calendar.sessions_in_range(first, last)
        sessions_by_label = {
            pd.Timestamp(session).strftime("%Y-%m-%d"): session for session in sessions
        }
        missing = [label for label in ordered_labels if label not in sessions_by_label]
        if missing:
            raise ValueError(
                f"execution-only v3 fixture contains non-session {calendar_id} "
                "labels: " + ", ".join(missing)
            )
        for label in ordered_labels:
            session = sessions_by_label[label]
            bounds[label] = (
                pd.Timestamp(calendar.session_open(session)).tz_convert("UTC"),
                pd.Timestamp(calendar.session_close(session)).tz_convert("UTC"),
            )

    windows = [
        SessionWindow.from_mapping(
            {
                "session_label": label,
                "open_timestamp": opened,
                "close_timestamp": closed,
            }
        )
        for label, (opened, closed) in bounds.items()
    ]
    return windows, bounds


def _long_form_rows(
    *,
    frames: Mapping[str, pd.DataFrame],
    symbols: list[str],
    execution_stream_id: str,
    labels: pd.Index,
    event_times: pd.DatetimeIndex,
    available_times: pd.DatetimeIndex,
) -> dict[str, list[Any]]:
    if not execution_stream_id:
        raise ValueError("execution-only v3 fixture requires an execution stream id")
    rows: dict[str, list[Any]] = {
        "source_row_id": [],
        "execution_stream_id": [],
        "symbol": [],
        "session_label": [],
        "event_timestamp": [],
        "available_timestamp": [],
        "open": [],
        "high": [],
        "low": [],
        "close": [],
        "volume": [],
    }
    # The shared Rust ingress validates the canonical `(event_timestamp,
    # source_row_id)` order.  A declared portfolio symbol order is user-facing
    # metadata and is not necessarily lexical, so rows at one timestamp must be
    # emitted in lexical symbol order while retaining the original frame values.
    ordered_symbols = sorted(symbols)
    for row_index, (label, event_time, available_time) in enumerate(
        zip(labels, event_times, available_times)
    ):
        for symbol in ordered_symbols:
            rows["source_row_id"].append(
                f"{execution_stream_id}:{row_index:08d}:{symbol}"
            )
            rows["execution_stream_id"].append(execution_stream_id)
            rows["symbol"].append(symbol)
            rows["session_label"].append(str(label))
            rows["event_timestamp"].append(event_time)
            rows["available_timestamp"].append(available_time)
            for field in _OHLCV_FIELDS:
                rows[field].append(float(frames[field].iloc[row_index][symbol]))
    return rows


def _execution_rows_schema() -> pa.Schema:
    return pa.schema(
        [
            pa.field("source_row_id", pa.string(), nullable=False),
            pa.field("execution_stream_id", pa.string(), nullable=False),
            pa.field("symbol", pa.string(), nullable=False),
            pa.field("session_label", pa.string(), nullable=False),
            pa.field("event_timestamp", pa.timestamp("ns", tz="UTC"), nullable=False),
            pa.field(
                "available_timestamp",
                pa.timestamp("ns", tz="UTC"),
                nullable=False,
            ),
            pa.field("open", pa.float64(), nullable=False),
            pa.field("high", pa.float64(), nullable=False),
            pa.field("low", pa.float64(), nullable=False),
            pa.field("close", pa.float64(), nullable=False),
            pa.field("volume", pa.float64(), nullable=False),
        ]
    )
