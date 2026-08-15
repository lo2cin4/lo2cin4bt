"""Multi-asset market data provider entrypoint.

This module is the runtime boundary between provider-specific download logic
and the backtester. Backtester code should ask this loader for normalized
market frames instead of calling provider APIs directly.
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Dict, List, NoReturn, Optional

import pandas as pd
import exchange_calendars as xcals  # type: ignore[import-untyped]

from dataloader import atomic_ingress_handoff as _atomic_handoff

from runtime_contracts.provider_authority import (
    MarketDataContractError,
    canonical_provider_id,
    load_provider_connector_authority,
    provider_connector_authority,
)


_AtomicIngressHandoff = _atomic_handoff._AtomicIngressHandoff
_atomic_json_bytes = _atomic_handoff._atomic_json_bytes
_atomic_thaw = _atomic_handoff._atomic_thaw
_validate_v3_atomic_ingress_payload = (
    _atomic_handoff._validate_v3_atomic_ingress_payload
)
build_v3_atomic_ingress_seal_request = (
    _atomic_handoff.build_v3_atomic_ingress_seal_request
)
build_v3_atomic_ingress_seal_request_after_all_reservations = (
    _atomic_handoff.build_v3_atomic_ingress_seal_request_after_all_reservations
)
materialize_v3_atomic_ingress_seal_request = (
    _atomic_handoff.materialize_v3_atomic_ingress_seal_request
)
materialize_v3_atomic_ingress_seal_request_after_budget_snapshot = (
    _atomic_handoff.materialize_v3_atomic_ingress_seal_request_after_budget_snapshot
)


_YFINANCE_DOWNLOAD_LOCK = threading.Lock()
_CSV_BATCH_ROWS = 8_192
_CSV_MAX_DECODED_BATCH_BYTES = 64 * 1024 * 1024
# This is the aggregate descriptor/session-window budget for one sealed
# bundle.  It is deliberately separate from the 8,192-row connector decode
# batch limit: a long execution stream plus one or more reference streams may
# legitimately contain more metadata rows while each connector batch remains
# bounded.
_V3_HANDOFF_METADATA_MAX_ROWS = 32_768
_V3_HANDOFF_METADATA_MAX_BYTES = 64 * 1024 * 1024
_CSV_OHLCV_FIELDS = ("open", "high", "low", "close", "volume")
_CSV_INGRESS_COLUMNS = (
    "source_row_id",
    "execution_stream_id",
    "symbol",
    "session_label",
    "event_timestamp",
    "available_timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
)
_TARGET_ARROW_CONNECTOR_ROUTES = {
    "binance_rust_v1": "rust_native",
    "coinbase_rust_v1": "rust_native",
    "yfinance_python_v1": "python_sealed",
    "futu_python_v1": "python_sealed",
    "ibkr_python_v1": "python_sealed",
    "xlsx_python_v1": "python_sealed",
    "csv_rust_v1": "file_rust",
    "parquet_rust_v1": "file_rust",
}


def _validate_external_feature_contracts(spec: Dict[str, Any]) -> None:
    """Reject legacy reference mappings before any provider I/O occurs."""

    features = spec.get("external_features")
    if features is None:
        return
    if not isinstance(features, list):
        raise MarketDataContractError(
            "external_feature_time_contract_required",
            "external_features must be a list of versioned time contracts",
            provider="external_feature",
        )
    for index, feature in enumerate(features):
        if (
            not isinstance(feature, dict)
            or feature.get("schema_version") != "external_feature_time.v1"
        ):
            raise MarketDataContractError(
                "external_feature_time_contract_required",
                "external features require the versioned event-time and available-time contract",
                provider="external_feature",
                details={
                    "feature_index": index,
                    "required_schema_version": "external_feature_time.v1",
                },
            )
        availability = feature.get("availability")
        if (
            not isinstance(availability, dict)
            or availability.get("event_time_field") != "event_timestamp"
            or availability.get("available_time_field") != "available_timestamp"
        ):
            raise MarketDataContractError(
                "external_feature_time_contract_invalid",
                "external feature availability evidence is incomplete",
                provider="external_feature",
                details={"feature_index": index},
            )


@dataclass(frozen=True)
class _FileIngressProjection:
    connector_id: str
    provider_id: str
    result_schema_version: str
    ingress_path: Path
    v2_projection_path: Path
    ingress_artifact_hash: str
    source_hash: str
    execution_stream: Dict[str, Any]
    session_model: Dict[str, Any]
    batch_rows: int


def validate_market_data_ingress_result_semantics(
    result: Dict[str, Any],
    *,
    expected_connector_id: str = "csv_rust_v1",
    expected_provider_id: str = "csv",
    expected_result_schema_version: str = "csv_market_data_ingress_result.v1",
    expected_error_code_namespace: str = "csv_ingress",
) -> None:
    """Reject cross-field ingress inconsistencies before any artifact is read."""

    def fail(suffix: str, message: str) -> NoReturn:
        raise MarketDataContractError(
            f"{expected_error_code_namespace}_{suffix}",
            message,
            provider=expected_provider_id,
            details={"connector_id": expected_connector_id},
        )

    if (
        result.get("schema_version") != expected_result_schema_version
        or result.get("connector_id") != expected_connector_id
        or result.get("transport") != "arrow_record_batch"
        or result.get("output_contract") != "market_data_ingress_batch.v1"
    ):
        fail(
            "result_header_invalid",
            "file ingress result does not name the expected Rust Arrow contract",
        )
    batches = result.get("batches")
    if not isinstance(batches, list) or result.get("batch_count") != len(batches):
        fail(
            "batch_count_mismatch",
            "file ingress result batch_count does not match batches",
        )
    source_hash = result.get("source_hash")
    if (
        not isinstance(source_hash, str)
        or len(source_hash) != 64
        or any(character not in "0123456789abcdef" for character in source_hash)
        or any(
            not isinstance(batch, dict)
            or not isinstance(batch.get("source_hash"), str)
            or len(batch["source_hash"]) != 64
            or any(
                character not in "0123456789abcdef"
                for character in batch["source_hash"]
            )
            for batch in batches
        )
    ):
        fail(
            "source_hash_invalid",
            "file ingress result and batch hashes must be lowercase SHA-256 identities",
        )
    row_counts: List[int] = []
    for batch in batches:
        count = batch.get("row_count") if isinstance(batch, dict) else None
        if not isinstance(count, int) or isinstance(count, bool) or count < 1:
            fail(
                "row_count_mismatch",
                "file ingress result row_count does not match batch rows",
            )
        row_counts.append(count)
    if sum(row_counts) != result.get("row_count"):
        fail(
            "row_count_mismatch",
            "file ingress result row_count does not match batch rows",
        )
    for sequence, batch in enumerate(batches):
        assert isinstance(batch, dict)
        batch_row_count = int(batch["row_count"])
        progress = batch.get("progress")
        if (
            batch.get("sequence") != sequence
            or not isinstance(progress, dict)
            or progress.get("rows_completed_semantics") != "batch_completed"
            or progress.get("rows_completed") != batch_row_count
            or progress.get("pages_completed") != sequence + 1
            or progress.get("source_unit_ordinal") != sequence + 1
        ):
            fail(
                "progress_invalid",
                "file ingress batch sequence and progress are inconsistent",
            )


def _canonical_file_execution_stream(
    execution_stream: Dict[str, Any],
    *,
    expected_connector_id: str,
    expected_provider_id: str,
) -> Dict[str, Any]:
    bar_spec = execution_stream.get("bar_spec")
    timestamp_semantics = execution_stream.get("timestamp_semantics")
    if not isinstance(bar_spec, dict) or not isinstance(timestamp_semantics, dict):
        raise MarketDataContractError(
            f"{expected_provider_id}_execution_contract_invalid",
            "file execution_stream requires bar_spec and timestamp_semantics",
            provider=expected_provider_id,
            details={"connector_id": expected_connector_id},
        )
    return {
        "stream_id": str(execution_stream.get("stream_id") or ""),
        "role": "execution",
        "row_key_kind": str(execution_stream.get("row_key_kind") or ""),
        "bar_spec": {
            "aggregation": bar_spec.get("aggregation"),
            "step": bar_spec.get("step"),
            "unit": bar_spec.get("unit"),
            "price_type": bar_spec.get("price_type"),
            "partial_final_bar_policy": bar_spec.get(
                "partial_final_bar_policy", "omit"
            ),
        },
        "timestamp_semantics": dict(timestamp_semantics),
    }


_CONNECTOR_AUTHORITY = load_provider_connector_authority()
_PROVIDER_ALIASES = {
    source_id: source_id
    for source_id, connector in _CONNECTOR_AUTHORITY["connectors"].items()
    if connector["source_kind"] == "provider"
}
_PROVIDER_ALIASES.update(
    {
        alias: binding["canonical_source_id"]
        for alias, binding in _CONNECTOR_AUTHORITY["aliases"].items()
        if binding["source_kind"] == "provider"
    }
)

_PROVIDER_BAR_CAPABILITIES = {
    "yfinance": {(1, "day")},
    "binance": {
        (1, "minute"),
        (3, "minute"),
        (5, "minute"),
        (15, "minute"),
        (30, "minute"),
        (1, "hour"),
        (2, "hour"),
        (4, "hour"),
        (6, "hour"),
        (8, "hour"),
        (12, "hour"),
        (1, "day"),
    },
    "coinbase": {
        (1, "minute"),
        (5, "minute"),
        (15, "minute"),
        (1, "hour"),
        (6, "hour"),
        (1, "day"),
    },
    "futu": {
        (1, "minute"),
        (5, "minute"),
        (15, "minute"),
        (30, "minute"),
        (1, "hour"),
        (1, "day"),
    },
    "ibkr": {
        (1, "minute"),
        (5, "minute"),
        (15, "minute"),
        (30, "minute"),
        (1, "hour"),
        (1, "day"),
    },
}

_IBKR_SINGLE_REQUEST_HISTORY_DAYS = {
    (1, "minute"): 1,
    (5, "minute"): 7,
    (15, "minute"): 7,
    (30, "minute"): 31,
    (1, "hour"): 31,
    (1, "day"): 365,
}


def _utc_timestamp(
    value: Any,
    *,
    provider: str,
    connector_id: str,
) -> pd.Timestamp:
    try:
        timestamp = pd.Timestamp(str(value))
    except (TypeError, ValueError) as exc:
        raise MarketDataContractError(
            "invalid_request_timestamp",
            f"{provider} request timestamp is invalid: {value}",
            provider=provider,
            details={"connector_id": connector_id},
        ) from exc
    if timestamp.tz is None:
        return timestamp.tz_localize("UTC")
    return timestamp.tz_convert("UTC")


def _requested_bar_seconds(step: int, unit: str) -> int:
    multiplier = {"minute": 60, "hour": 3600, "day": 86400}.get(unit)
    if multiplier is None:
        raise ValueError(f"request preflight does not support unit={unit}")
    return step * multiplier


def _ceil_div(value: int, divisor: int) -> int:
    return (value + divisor - 1) // divisor


def _request_preflight(
    spec: Dict[str, Any],
    *,
    provider: str,
    step: int,
    unit: str,
    max_bars_per_request: Optional[int],
) -> Dict[str, Any]:
    connector_id = provider_connector_authority(provider)["connector_id"]
    pagination_kind = "pages" if max_bars_per_request is not None else "not_applicable"
    start_raw = spec.get("start") or spec.get("start_date")
    end_raw = spec.get("end") or spec.get("end_date")
    if not start_raw or not end_raw:
        return {
            "connector_id": connector_id,
            "status": "not_requested",
            "requested_range": None,
            "estimated_rows": None,
            "estimated_pages": None,
            "estimated_requests": None,
            "pagination_kind": pagination_kind,
            "estimate_kind": "not_requested",
            "estimate_basis": "request_range_incomplete",
            "size_policy": "explicit_user_visible",
        }

    start = _utc_timestamp(
        start_raw,
        provider=provider,
        connector_id=connector_id,
    )
    end = _utc_timestamp(
        end_raw,
        provider=provider,
        connector_id=connector_id,
    )
    if end <= start:
        raise MarketDataContractError(
            "request_range_invalid",
            f"{provider} request end must be after start",
            provider=provider,
            details={"connector_id": connector_id},
        )
    symbols = spec.get("symbols")
    symbol_count = len(symbols) if isinstance(symbols, list) and symbols else 1
    bar_seconds = _requested_bar_seconds(step, unit)
    bar_nanoseconds = bar_seconds * 1_000_000_000
    if provider in {"binance", "coinbase"}:
        start_nanoseconds = int(start.value)
        end_nanoseconds = int(end.value)
        if (
            start_nanoseconds % bar_nanoseconds != 0
            or end_nanoseconds % bar_nanoseconds != 0
        ):
            raise MarketDataContractError(
                "request_range_misaligned",
                f"{provider} request range must be aligned to the requested bar duration",
                provider=provider,
                details={"connector_id": connector_id},
            )
        rows_per_symbol = (end_nanoseconds - start_nanoseconds) // bar_nanoseconds
        estimate_kind = "exact"
        estimate_basis = "crypto_24_7_duration"
    else:
        calendar = xcals.get_calendar("XNYS")
        last_inclusive = (end - pd.Timedelta(1, unit="ns")).date()
        sessions = calendar.sessions_in_range(start.date(), last_inclusive)
        rows_per_symbol = 0
        for session in sessions:
            session_open = calendar.session_open(session)
            session_close = calendar.session_close(session)
            clipped_start = max(start, session_open)
            clipped_end = min(end, session_close)
            if clipped_end <= clipped_start:
                continue
            if unit == "day":
                rows_per_symbol += 1
                continue
            session_open_ns = int(session_open.value)
            first_slot = _ceil_div(
                int(clipped_start.value) - session_open_ns,
                bar_nanoseconds,
            )
            last_slot_exclusive = _ceil_div(
                int(clipped_end.value) - session_open_ns,
                bar_nanoseconds,
            )
            rows_per_symbol += max(0, last_slot_exclusive - first_slot)
        estimate_kind = "calendar_estimate"
        estimate_basis = "official_session_capacity"
    estimated_rows = rows_per_symbol * symbol_count
    if max_bars_per_request is None:
        estimated_pages = None
        estimated_requests = 1 if provider == "yfinance" else symbol_count
    else:
        estimated_pages = symbol_count * _ceil_div(
            rows_per_symbol,
            max_bars_per_request,
        )
        estimated_requests = None
    return {
        "connector_id": connector_id,
        "requested_range": {
            "start": str(start_raw),
            "end": str(end_raw),
            "interval_boundary": "left_closed_right_open",
        },
        "estimated_rows": estimated_rows,
        "estimated_pages": estimated_pages,
        "estimated_requests": estimated_requests,
        "pagination_kind": pagination_kind,
        "estimate_kind": estimate_kind,
        "estimate_basis": estimate_basis,
        "size_policy": "explicit_user_visible",
    }


def provider_timeframe_capability(spec: Dict[str, Any]) -> Dict[str, Any]:
    """Return the complete fail-closed capability for one requested external stream."""

    provider_raw = str(spec.get("provider") or spec.get("source") or "").strip().lower()
    try:
        provider = canonical_provider_id(provider_raw)
    except ValueError as exc:
        raise MarketDataContractError(
            "unknown_provider",
            f"Unsupported certified provider: {provider_raw or '<missing>'}",
            provider=provider_raw or "unknown",
            details={"connector_id": None},
        ) from exc
    connector_id = provider_connector_authority(provider)["connector_id"]
    execution_stream = spec.get("execution_stream")
    if not isinstance(execution_stream, dict):
        raise MarketDataContractError(
            "missing_execution_stream",
            f"{provider} requires the typed execution_stream",
            provider=provider,
            details={"connector_id": connector_id},
        )
    bar_spec = execution_stream.get("bar_spec")
    if not isinstance(bar_spec, dict):
        raise MarketDataContractError(
            "unsupported_bar_type",
            f"{provider} requires execution_stream.bar_spec",
            provider=provider,
            details={"connector_id": connector_id},
        )
    step = bar_spec.get("step")
    unit = str(bar_spec.get("unit") or "")
    if not isinstance(step, int) or isinstance(step, bool):
        raise MarketDataContractError(
            "unsupported_timeframe",
            f"{provider} does not support execution bar_spec step={step}, unit={unit}",
            provider=provider,
            details={
                "connector_id": connector_id,
                "bar_spec": {"step": step, "unit": unit},
            },
        )
    pair = (step, unit)
    if pair not in _PROVIDER_BAR_CAPABILITIES[provider]:
        raise MarketDataContractError(
            "unsupported_timeframe",
            f"{provider} does not support execution bar_spec step={step}, unit={unit}",
            provider=provider,
            details={
                "connector_id": connector_id,
                "bar_spec": {"step": step, "unit": unit},
            },
        )
    depth: Dict[str, Any]
    pagination: Dict[str, Any]
    if provider == "ibkr":
        depth = {
            "kind": "bounded",
            "amount": _IBKR_SINGLE_REQUEST_HISTORY_DAYS[pair],
            "unit": "calendar_day",
        }
        pagination = {"mode": "not_supported", "max_bars_per_request": None}
    else:
        depth = {"kind": "unbounded", "amount": None, "unit": None}
        max_bars = {"binance": 1000, "coinbase": 300, "futu": 1000}.get(provider)
        pagination = {
            "mode": "required" if max_bars is not None else "not_supported",
            "max_bars_per_request": max_bars,
        }
    timezone = (
        "UTC" if provider in {"binance", "coinbase", "ibkr"} else "America/New_York"
    )
    calendar_id = "CRYPTO_24_7" if provider in {"binance", "coinbase"} else "XNYS"
    session_scope = "24x7" if provider in {"binance", "coinbase"} else "regular"
    precision = "millisecond" if provider == "binance" else "second"
    price_basis = str(spec.get("adjustment_policy") or "")
    return {
        "schema_version": "provider_timeframe_capability.v1",
        "contract_id": "lo2cin4bt.provider_timeframe_capability.v1",
        "provider_id": provider,
        "market_data_kind": "bars",
        "source_kind": "external",
        "connector": provider_connector_authority(provider),
        "request_preflight": _request_preflight(
            spec,
            provider=provider,
            step=step,
            unit=unit,
            max_bars_per_request=pagination["max_bars_per_request"],
        ),
        "supported_timeframes": [
            {
                "aggregation": "time",
                "step": step,
                "unit": unit,
                "price_types": ["last"],
                "alignments": ["session_open"],
                "calendar_ids": [calendar_id],
                "history": {"depth": depth, "pagination": pagination},
                "timestamp_semantics": {
                    "timestamp_convention": "bar_open",
                    "precision": precision,
                    "timezone": timezone,
                    "availability": "bar_close",
                },
                "session_scopes": [session_scope],
                "price_policy": {
                    "price_basis": price_basis,
                    "corporate_action_policy": (
                        "provider_applied"
                        if (
                            provider == "yfinance"
                            and price_basis == "split_dividend_adjusted"
                        )
                        or (
                            provider == "ibkr"
                            and price_basis
                            in {"split_adjusted", "split_dividend_adjusted"}
                        )
                        else "not_available"
                    ),
                },
                "quality_policy": {
                    "missing_bar_policy": (
                        "synthesize_zero_volume_carry"
                        if provider == "binance"
                        else "fail"
                    ),
                    "duplicate_timestamp_policy": "fail",
                    "out_of_order_policy": "fail",
                },
            }
        ],
        "unsupported_request_policy": {
            "unsupported_timeframe": "fail",
            "unavailable_history_depth": "fail",
            "unsupported_session_scope": "fail",
            "unsupported_price_basis": "fail",
            "incompatible_timestamp_semantics": "fail",
            "provider_fallback": "forbidden",
            "frequency_fallback": "forbidden",
        },
    }


def market_data_spec_from_requirements(
    requirements: Dict[str, Any],
    stream_binding: Dict[str, Any],
) -> Dict[str, Any]:
    """Compile EngineRequest data requirements into one provider-adapter spec."""

    if not isinstance(requirements, dict) or not requirements:
        raise ValueError("EngineRequest data_requirements are required")
    provider_config = requirements.get("provider_config")
    spec = dict(provider_config) if isinstance(provider_config, dict) else {}
    bar_time = requirements.get("bar_time")
    if not isinstance(bar_time, dict):
        raise ValueError("EngineRequest data_requirements.bar_time is required")
    session_model = bar_time.get("session_model")
    if not isinstance(session_model, dict):
        raise ValueError("EngineRequest bar_time.session_model is required")
    price_model = bar_time.get("price_model")
    if not isinstance(price_model, dict):
        raise ValueError("EngineRequest bar_time.price_model is required")
    execution_stream_id = str(stream_binding.get("execution_stream_id") or "")
    if not execution_stream_id:
        raise ValueError(
            "EngineRequest strategy.stream_binding.execution_stream_id is required"
        )
    streams = bar_time.get("streams")
    if not isinstance(streams, list):
        raise ValueError("EngineRequest bar_time.streams is required")
    bound_stream = next(
        (
            stream
            for stream in streams
            if isinstance(stream, dict)
            and stream.get("stream_id") == execution_stream_id
        ),
        None,
    )
    if not isinstance(bound_stream, dict):
        raise ValueError(
            "EngineRequest execution_stream_id must reference a bar_time stream"
        )
    source = bound_stream.get("source")
    if (
        bound_stream.get("role") != "execution"
        or not isinstance(source, dict)
        or source.get("kind") != "external"
    ):
        raise ValueError("Bound execution stream must be an external execution stream")
    provider = str(requirements.get("provider") or "")
    if source.get("provider_id") != provider:
        raise ValueError("Bound execution stream provider_id must match provider")
    bar_spec = bound_stream.get("bar_spec")
    semantics = bound_stream.get("timestamp_semantics")
    if not isinstance(bar_spec, dict) or not isinstance(semantics, dict):
        raise ValueError(
            "Bound execution stream requires bar_spec and timestamp_semantics"
        )
    row_key_kind = (
        "session_label"
        if bar_spec.get("unit") in {"day", "week", "month"}
        else "event_timestamp"
    )
    supported_shape = (
        bar_spec.get("step") == 1
        and bar_spec.get("unit") == "day"
        and row_key_kind == "session_label"
    ) or (
        bar_spec.get("unit") in {"minute", "hour"} and row_key_kind == "event_timestamp"
    )
    if not supported_shape:
        raise ValueError(
            "Provider execution stream supports only one-day session_label bars "
            "or minute/hour event_timestamp bars"
        )
    execution_stream = {
        **bound_stream,
        "session_scope": session_model.get("session_scope"),
        "row_key_kind": row_key_kind,
        "timestamp_semantics": {
            **semantics,
            "external_execution_sequence_column": ("external_execution_sequence"),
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
    canonical = {
        "bundle_schema_version": requirements.get("bundle_schema_version"),
        "provider": provider,
        "symbols": requirements.get("symbols"),
        "calendar_id": session_model.get("calendar_id"),
        "timezone": session_model.get("timezone"),
        "session_model": session_model,
        "execution_stream": execution_stream,
        "adjustment_policy": price_model.get("price_basis"),
        "bar_time": bar_time,
        "start_date": requirements.get("start_date"),
        "end_date": requirements.get("end_date"),
        "start_policy": requirements.get("start_policy"),
        "external_features": requirements.get("external_features"),
        "benchmark": requirements.get("benchmark"),
    }
    for key, value in canonical.items():
        if value not in (None, "", []):
            spec[key] = value
    if not spec.get("symbols"):
        raise ValueError("EngineRequest data_requirements.symbols must not be empty")
    return spec


def _normalize_time_index(values: Any, *, index_kind: str) -> pd.DatetimeIndex:
    index = pd.DatetimeIndex(pd.to_datetime(values, errors="coerce"))
    if index.isna().any():
        raise ValueError("market data contains invalid timestamps")
    if index_kind == "session_label":
        return index.tz_localize(None).normalize()
    if index_kind != "event_timestamp":
        raise ValueError(f"Unknown market data index_kind: {index_kind}")
    if index.tz is None:
        raise ValueError(
            "event_timestamp market data requires timezone-aware timestamps"
        )
    return index.tz_convert("UTC")


def _sha256_path(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


__all__ = [name for name in globals() if not name.startswith("__")]
