"""Owned v2.3.0 calendar-chain fixtures."""

from __future__ import annotations

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from backtester.EngineRequest_backtester import build_engine_request, engine_request_hash
from dataloader.market_data_bundle import (
    ExecutionIngressArtifact,
    ReferenceIngressArtifact,
    SessionWindow,
    build_v3_atomic_draft_manifest,
)
from dataloader.market_data_loader import (
    build_v3_atomic_ingress_seal_request,
    market_data_spec_from_requirements,
)
from runtime_contracts.calendar_windows import (
    CalendarWindowResolution,
    resolve_calendar_window,
    session_window_records,
)


ROOT = Path(__file__).resolve().parents[2]
PUBLIC_CONFIG = (
    ROOT
    / "backtester"
    / "contracts"
    / "strategy"
    / "examples"
    / "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json"
)
PRIVATE_QQVIX_CONFIG = (
    ROOT / "workspace" / "runs" / "strategy-run-qqq-vix-250d-7sigma-mean-reversion.json"
)
ENGINE_BINARY_ENV = "LO2CIN4BT_A_ENGINE_SERVICE_BIN"
ENGINE_BINARY_SHA_ENV = "LO2CIN4BT_A_ENGINE_SERVICE_SHA256"


@dataclass(frozen=True)
class CalendarChainCase:
    start_label: str
    end_exclusive: str
    config: dict[str, Any]
    request: dict[str, Any]
    resolution: CalendarWindowResolution
    feature_spec: dict[str, Any]
    execution_rows: tuple[dict[str, Any], ...]
    reference_rows: tuple[dict[str, Any], ...]


def _iso(value: pd.Timestamp) -> str:
    return value.isoformat().replace("+00:00", "Z")


def _vix_config(
    start_label: str,
    end_exclusive: str,
    *,
    calendar_timezone: str,
) -> dict[str, Any]:
    config = json.loads(PUBLIC_CONFIG.read_text(encoding="utf-8"))
    config["simulation"] = {"account": {"balance_mode": "normalized_equity"}}
    config["data"].pop("tradable_benchmark", None)
    feature = config["data"]["external_features"][0]
    feature["feature_id"] = "vix_close"
    feature["source"]["symbol"] = "^VIX"
    feature["source"]["window"] = {
        "start": f"{start_label}T00:00:00Z",
        "end_exclusive": f"{end_exclusive}T00:00:00Z",
    }
    feature["calendar_id"] = "XNYS"
    feature["timezone"] = calendar_timezone
    feature["alignment"]["destination_calendar_id"] = "XNYS"
    feature["alignment"]["destination_timezone"] = calendar_timezone
    config["data"]["start_date"] = start_label
    config["data"]["end_date"] = (
        pd.Timestamp(end_exclusive).date() - pd.Timedelta(days=1)
    ).isoformat()
    config["computed_fields"][0]["name"] = "vix_return"
    config["computed_fields"][0]["source"] = "vix_close"
    config["computed_fields"][0]["period"] = 250
    config["computed_fields"][0]["evaluation_domain"]["feature_id"] = "vix_close"
    config["signals"]["position_decision"]["field"] = "vix_return"
    config["fill_model"]["actions"] = [
        {
            "signal": "position_decision",
            "offset_bars": 1,
            "price": "open",
            "action": "apply_position_decision",
        }
    ]
    return config


def _qqq_vix_regression_config(
    start_label: str, end_exclusive: str, *, calendar_timezone: str,
) -> dict[str, Any]:
    """Author the documented calendar regression with entirely test-owned inputs."""
    config = _vix_config(start_label, end_exclusive, calendar_timezone=calendar_timezone)
    config["universe"]["symbols"] = ["QQQ"]
    config["data"].pop("benchmark", None)
    config["platform"]["strategy_preset_id"] = "single_asset_signal"
    config["metadata"]["strategy_id"] = "qqq_vix_calendar_regression"
    config["computed_fields"][0].update(name="vix_zscore_250", op="indicator.zscore")
    config["signals"] = {
        "entry": {"field": "vix_zscore_250", "op": "gt", "value": 7},
        "exit": {"field": "vix_zscore_250", "op": "le", "value": 0},
    }
    config["allocation"] = {
        "method": "position_state", "target_weight": 1.0, "cash_policy": "keep_unallocated_cash"
    }
    config["fill_model"]["actions"] = [
        {"signal": signal, "offset_bars": 1, "price": "open", "action": action}
        for signal, action in (("entry", "enter"), ("exit", "exit"))
    ]
    config["risk"].update(long_short="long_only", allow_short=False)
    return config


def _private_qqq_vix_config(
    *,
    start_label: str,
    end_exclusive: str,
) -> dict[str, Any]:
    """Load the current private strategy shape without changing its semantics."""

    config = json.loads(PRIVATE_QQVIX_CONFIG.read_text(encoding="utf-8"))
    config["data"]["start_date"] = start_label
    config["data"]["end_date"] = (
        pd.Timestamp(end_exclusive).date() - pd.Timedelta(days=1)
    ).isoformat()
    config["data"]["external_features"][0]["source"]["window"] = {
        "start": f"{start_label}T00:00:00Z",
        "end_exclusive": f"{end_exclusive}T00:00:00Z",
    }
    return config


def _synthetic_rows(
    resolution: CalendarWindowResolution,
    *,
    execution_symbol: str = "SNDK",
    reference_features: list[dict[str, Any]] | None = None,
) -> tuple[tuple[dict[str, Any], ...], tuple[dict[str, Any], ...]]:
    execution: list[dict[str, Any]] = []
    reference: list[dict[str, Any]] = []
    features = reference_features or [
        {"feature_id": "vix_close", "source": {"symbol": "^VIX"}}
    ]
    for ordinal, session in enumerate(resolution.sessions):
        close = session.close_timestamp
        execution_available = close + pd.Timedelta(seconds=1)
        label = session.session_label
        close_value = 100.0 + ordinal
        execution.append(
            {
                "source_row_id": f"synthetic-{execution_symbol}-execution-{label}",
                "execution_stream_id": "execution_daily",
                "symbol": execution_symbol,
                "session_label": label,
                "event_timestamp": _iso(close),
                "available_timestamp": _iso(execution_available),
                "open": close_value - 0.5,
                "high": close_value + 1.0,
                "low": close_value - 1.0,
                "close": close_value,
                "volume": 1_000_000.0 + ordinal,
            }
        )
        for feature in features:
            feature_id = str(feature["feature_id"])
            symbol = str(feature["source"]["symbol"])
            lag = str(feature.get("availability", {}).get("lag", "PT1S"))
            if lag == "PT0S":
                lag_delta = pd.Timedelta(0)
            elif lag.startswith("PT") and lag.endswith("S"):
                lag_delta = pd.Timedelta(seconds=float(lag[2:-1]))
            else:
                raise ValueError(f"unsupported fixture lag: {lag}")
            available = close + lag_delta
            value = (
                20.0 + ordinal / 100.0
                if feature_id == "vix_close"
                else close_value
            )
            reference.append(
                {
                    "feature_id": feature_id,
                    "symbol": symbol,
                    "value": value,
                    "event_timestamp": _iso(close),
                    "available_timestamp": _iso(available),
                    "source_session_label": label,
                    "source_row_id": f"synthetic-{feature_id}-{label}",
                }
            )
    return tuple(execution), tuple(reference)


def build_calendar_chain_case(
    *,
    start_label: str,
    end_exclusive: str,
) -> CalendarChainCase:
    start = f"{start_label}T00:00:00Z"
    end = f"{end_exclusive}T00:00:00Z"
    resolution = resolve_calendar_window("XNYS", start, end)
    config = _vix_config(
        start_label,
        end_exclusive,
        calendar_timezone=resolution.timezone,
    )
    request = build_engine_request(
        config,
        request_id=f"v230-calendar-{start_label}",
    )
    feature_spec = dict(request["data_requirements"]["external_features"][0])
    execution_rows, reference_rows = _synthetic_rows(
        resolution,
        reference_features=request["data_requirements"]["external_features"],
    )
    return CalendarChainCase(
        start_label=start_label,
        end_exclusive=end_exclusive,
        config=config,
        request=request,
        resolution=resolution,
        feature_spec=feature_spec,
        execution_rows=execution_rows,
        reference_rows=reference_rows,
    )


def build_qqq_vix_regression_case(
    *, start_label: str = "2006-09-11", end_exclusive: str = "2026-09-10",
) -> CalendarChainCase:
    resolution = resolve_calendar_window(
        "XNYS", f"{start_label}T00:00:00Z", f"{end_exclusive}T00:00:00Z"
    )
    config = _qqq_vix_regression_config(
        start_label, end_exclusive, calendar_timezone=resolution.timezone
    )
    request = build_engine_request(config, request_id=f"qqq-vix-calendar-regression-{start_label}")
    features = request["data_requirements"]["external_features"]
    execution_rows, reference_rows = _synthetic_rows(
        resolution, execution_symbol="QQQ", reference_features=features
    )
    return CalendarChainCase(
        start_label, end_exclusive, config, request, resolution, dict(features[0]),
        execution_rows, reference_rows,
    )


def build_private_qqq_vix_case(
    *,
    start_label: str = "2006-09-11",
    end_exclusive: str = "2026-09-10",
) -> CalendarChainCase:
    """Build an in-memory faithful copy of the current private QQQ/VIX input.

    Only the raw/provider rows are synthetic and test-owned. The private config's
    decision, scoring, lookback, allocation, calendars, lag, and offsets remain
    loaded unchanged so this case cannot silently become the public example.
    """

    resolution = resolve_calendar_window(
        "XNYS",
        f"{start_label}T00:00:00Z",
        f"{end_exclusive}T00:00:00Z",
    )
    config = _private_qqq_vix_config(
        start_label=start_label,
        end_exclusive=end_exclusive,
    )
    request = build_engine_request(
        config,
        request_id=(
            "v230-calendar-private-qqq-vix"
            if start_label == "2006-09-11" and end_exclusive == "2026-09-10"
            else f"v230-calendar-private-qqq-vix-start-{start_label}"
        ),
    )
    feature_spec = dict(request["data_requirements"]["external_features"][0])
    execution_rows, reference_rows = _synthetic_rows(
        resolution,
        execution_symbol="QQQ",
        reference_features=request["data_requirements"]["external_features"],
    )
    return CalendarChainCase(
        start_label=start_label,
        end_exclusive=end_exclusive,
        config=config,
        request=request,
        resolution=resolution,
        feature_spec=feature_spec,
        execution_rows=execution_rows,
        reference_rows=reference_rows,
    )


def validate_causal_rows(case: CalendarChainCase) -> None:
    expected_labels = {
        item["session_label"] for item in session_window_records(case.resolution)
    }
    expected_features = {
        str(item["feature_id"])
        for item in case.request["data_requirements"]["external_features"]
    }
    seen: set[tuple[str, str]] = set()
    for row in case.reference_rows:
        feature_id = str(row["feature_id"])
        label = str(row["source_session_label"])
        key = (feature_id, label)
        if (
            feature_id not in expected_features
            or key in seen
            or label not in expected_labels
        ):
            raise AssertionError(f"reference session identity is invalid: {key}")
        seen.add(key)
        event = pd.Timestamp(row["event_timestamp"])
        available = pd.Timestamp(row["available_timestamp"])
        feature = next(
            item
            for item in case.request["data_requirements"]["external_features"]
            if str(item["feature_id"]) == feature_id
        )
        lag = str(feature.get("availability", {}).get("lag", "PT1S"))
        expected_lag = pd.Timedelta(0) if lag == "PT0S" else pd.Timedelta(seconds=float(lag[2:-1]))
        if available != event + expected_lag:
            raise AssertionError(f"available_timestamp does not derive from {lag}")
        if event.tz is None:
            raise AssertionError("synthetic event timestamp must be UTC-aware")
    if seen != {
        (feature_id, label)
        for feature_id in expected_features
        for label in expected_labels
    }:
        raise AssertionError("reference rows do not cover the resolved schedule")
    if len(case.execution_rows) != len(expected_labels):
        raise AssertionError("execution row count diverged from the resolved schedule")
    if len(case.reference_rows) != len(expected_labels) * len(expected_features):
        raise AssertionError("reference row count diverged from feature schedule coverage")
    if case.config["computed_fields"][0]["period"] != 250:
        raise AssertionError("250-observation warmup was changed")
    feature = case.config["data"]["external_features"][0]
    if feature["availability"]["lag"] != "PT1S":
        raise AssertionError("feature lag contract was changed")
    if feature["alignment"]["carry_policy"] != "forbidden":
        raise AssertionError("carry policy was changed")
    offsets = [item["offset_bars"] for item in case.config["fill_model"]["actions"]]
    if not offsets or any(offset != 1 for offset in offsets):
        raise AssertionError("next-open offset was changed")


def validate_request_integrity(request: dict[str, Any]) -> None:
    if request.get("request_hash") != engine_request_hash(request):
        raise ValueError("engine request hash mismatch")


def _write_parquet(path: Path, rows: list[dict[str, Any]]) -> None:
    frame = pd.DataFrame(rows)
    for name in (
        "event_timestamp",
        "available_timestamp",
        "open_timestamp",
        "close_timestamp",
    ):
        if name in frame:
            frame[name] = pd.to_datetime(frame[name], utc=True)
    path.parent.mkdir(parents=True, exist_ok=True)
    table = pa.Table.from_pandas(frame, preserve_index=False)
    timestamp = pa.timestamp("ns", tz="UTC")
    schemas = {
        "execution_rows.parquet": pa.schema(
            [
                pa.field("source_row_id", pa.string(), nullable=False),
                pa.field("execution_stream_id", pa.string(), nullable=False),
                pa.field("symbol", pa.string(), nullable=False),
                pa.field("session_label", pa.string(), nullable=False),
                pa.field("event_timestamp", timestamp, nullable=False),
                pa.field("available_timestamp", timestamp, nullable=False),
                pa.field("open", pa.float64(), nullable=False),
                pa.field("high", pa.float64(), nullable=False),
                pa.field("low", pa.float64(), nullable=False),
                pa.field("close", pa.float64(), nullable=False),
                pa.field("volume", pa.float64(), nullable=False),
            ]
        ),
        "reference_market_direction.parquet": pa.schema(
            [
                pa.field("feature_id", pa.string(), nullable=False),
                pa.field("symbol", pa.string(), nullable=False),
                pa.field("value", pa.float64(), nullable=False),
                pa.field("event_timestamp", timestamp, nullable=False),
                pa.field("available_timestamp", timestamp, nullable=False),
                pa.field("source_session_label", pa.string(), nullable=False),
                pa.field("source_row_id", pa.string(), nullable=False),
            ]
        ),
        "session_windows_xnys.parquet": pa.schema(
            [
                pa.field("calendar_id", pa.string(), nullable=False),
                pa.field("session_label", pa.string(), nullable=False),
                pa.field("open_timestamp", timestamp, nullable=False),
                pa.field("close_timestamp", timestamp, nullable=False),
                pa.field("session_kind", pa.string(), nullable=False),
            ]
        ),
    }
    schema = schemas.get(path.name)
    if path.name.startswith("reference_"):
        schema = schemas["reference_market_direction.parquet"]
    if schema is not None:
        table = table.cast(schema)
    pq.write_table(table, path)


def stage_synthetic_ingress(case: CalendarChainCase, root: Path) -> Path:
    root = root.resolve()
    tables = root / "tables"
    tables.mkdir(parents=True, exist_ok=True)
    _write_parquet(tables / "execution_rows.parquet", list(case.execution_rows))
    feature_ids = {
        str(item["feature_id"])
        for item in case.request["data_requirements"]["external_features"]
    }
    for feature_id in feature_ids:
        _write_parquet(
            tables / f"reference_{feature_id}.parquet",
            [
                row
                for row in case.reference_rows
                if str(row["feature_id"]) == feature_id
            ],
        )
    _write_parquet(
        tables / "session_windows_xnys.parquet",
        [
            {
                "calendar_id": "XNYS",
                "session_label": item["session_label"],
                "open_timestamp": item["open_timestamp"],
                "close_timestamp": item["close_timestamp"],
                "session_kind": "regular",
            }
            for item in session_window_records(case.resolution)
        ],
    )
    return root


def _artifact_capability(
    root: Path,
    relative: Path,
    digest: str,
    *,
    role: str,
) -> dict[str, str]:
    return {
        "schema_version": "loader_artifact_capability.v1",
        "ownership_token": f"v230-calendar-{role}-{digest[:16]}",
        "allocator_root": str(root),
        "artifact_relative_path": relative.as_posix(),
        "expected_hash": digest,
        "stream_role": role,
        "canonical_source_id": (
            "execution_daily" if role == "execution" else "vix_close"
        ),
        "cleanup_authority": "exact_allocator_issued_root_only",
    }


def build_atomic_request(
    case: CalendarChainCase,
    ingress_root: Path,
) -> dict[str, Any]:
    root = ingress_root.resolve()
    execution_path = root / "tables" / "execution_rows.parquet"
    execution_hash = hashlib.sha256(execution_path.read_bytes()).hexdigest()
    windows = tuple(
        SessionWindow.from_mapping(item)
        for item in session_window_records(case.resolution)
    )
    execution = ExecutionIngressArtifact(
        artifact_root=root,
        artifact_relative_path=execution_path.relative_to(root),
        content_hash=execution_hash,
        capability=_artifact_capability(
            root,
            execution_path.relative_to(root),
            execution_hash,
            role="execution",
        ),
        metadata_accounting={},
        provider_id="yfinance",
        connector_id="test_v230_calendar_synthetic_v1",
        source_identity={
            "schema_version": "connector_source_identity.v1",
            "stream_role": "execution",
            "source_kind": "synthetic_fixture",
            "canonical_source_id": "execution_daily",
            "provider_id": "yfinance",
            "connector_id": "test_v230_calendar_synthetic_v1",
        },
        session_windows=windows,
        calendar_rules_version=case.resolution.calendar_rules_version,
    )
    references = []
    for feature_spec in case.request["data_requirements"]["external_features"]:
        feature_id = str(feature_spec["feature_id"])
        reference_path = root / "tables" / f"reference_{feature_id}.parquet"
        reference_hash = hashlib.sha256(reference_path.read_bytes()).hexdigest()
        references.append(
            ReferenceIngressArtifact(
                feature_spec=feature_spec,
                connector_id="test_v230_calendar_synthetic_v1",
                session_windows=windows,
                calendar_rules_version=case.resolution.calendar_rules_version,
                artifact_root=root,
                artifact_relative_path=reference_path.relative_to(root),
                content_hash=reference_hash,
                capability=_artifact_capability(
                    root,
                    reference_path.relative_to(root),
                    reference_hash,
                    role="reference",
                ),
                source_identity={
                    "schema_version": "connector_source_identity.v1",
                    "stream_role": "reference",
                    "source_kind": "synthetic_fixture",
                    "canonical_source_id": feature_id,
                    "provider_id": "yfinance",
                    "connector_id": "test_v230_calendar_synthetic_v1",
                },
            )
        )
    from dataloader.market_data_loader_support import _V3_HANDOFF_METADATA_MAX_ROWS
    return build_v3_atomic_ingress_seal_request(execution, references, max_rows=_V3_HANDOFF_METADATA_MAX_ROWS)


def build_draft_manifest(
    case: CalendarChainCase,
    atomic_request: dict[str, Any],
) -> dict[str, Any]:
    spec = market_data_spec_from_requirements(
        case.request["data_requirements"],
        case.request["strategy"]["stream_binding"],
    )
    return build_v3_atomic_draft_manifest(spec, atomic_request)


def explicit_engine_binary() -> tuple[Path, str] | None:
    """Return A's verified binary only; never resolve or invoke Cargo."""

    raw_path = os.environ.get(ENGINE_BINARY_ENV, "").strip()
    expected = os.environ.get(ENGINE_BINARY_SHA_ENV, "").strip().lower()
    if not raw_path or not expected:
        return None
    path = Path(raw_path).expanduser().resolve()
    if not path.is_file():
        return None
    actual = hashlib.sha256(path.read_bytes()).hexdigest()
    if actual != expected:
        raise RuntimeError("A engine binary hash does not match the supplied hash")
    return path, actual
