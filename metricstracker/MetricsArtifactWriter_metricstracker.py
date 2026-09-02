"""Persist canonical Rust metrics results without recomputing in Python."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Dict, Mapping

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from runtime_transport.rust_core_bridge import (
    run_metrics_parquet_preflight_via_cli,
    run_metrics_parquet_via_cli,
)
from utils.filename_utils import bounded_filename_stem


class MetricsPreflightError(RuntimeError):
    """Stable, user-actionable rejection before the heavy Rust metrics call."""

    def __init__(self, code: str, cause: str) -> None:
        self.code = str(code).strip() or "metrics_preflight.unknown"
        self.cause = str(cause).strip() or "metrics preflight rejected the request"
        super().__init__(f"{self.code}: {self.cause}")


def build_metrics_time_contract(
    bar_time_contract: Mapping[str, Any] | None,
    *,
    periods_per_year: int,
) -> dict[str, Any]:
    """Project the canonical bar-time contract into metrics_time_contract.v1.

    This is a pass-through projection only.  Rust remains the sole owner of
    timestamp matching, session projection, and metric calculation.
    """

    if bar_time_contract is None:
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "data.bar_time must be provided as bar_time_contract.v1",
        )
    source = dict(bar_time_contract)
    if source.get("schema_version") != "bar_time_contract.v1":
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_schema_unknown",
            "data.bar_time must use bar_time_contract.v1",
        )
    session_model = source.get("session_model")
    timestamp_model = source.get("timestamp_model")
    streams = source.get("streams")
    if not isinstance(session_model, Mapping) or not isinstance(timestamp_model, Mapping):
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "bar-time session_model and timestamp_model are required",
        )
    if not isinstance(streams, list):
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "bar-time execution streams are required",
        )
    execution_streams = [
        item for item in streams if isinstance(item, Mapping) and item.get("role") == "execution"
    ]
    if len(execution_streams) != 1:
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "exactly one canonical execution stream is required for metrics",
        )
    stream = execution_streams[0]
    bar_spec = stream.get("bar_spec")
    timestamp_semantics = stream.get("timestamp_semantics")
    if not isinstance(bar_spec, Mapping) or not isinstance(timestamp_semantics, Mapping):
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "execution stream bar_spec and timestamp_semantics are required",
        )
    unit = str(bar_spec.get("unit") or "").strip().lower()
    if not unit:
        raise MetricsPreflightError(
            "metrics_preflight.time_contract_missing",
            "execution stream bar_spec.unit is required",
        )
    grain = "event" if unit in {"second", "minute", "hour"} else "session"
    return {
        "schema_version": "metrics_time_contract.v1",
        "event_time": "Time",
        "session_label": "Session_label",
        "available_at": str(timestamp_semantics.get("availability_policy") or "").strip(),
        "timezone": str(timestamp_model.get("time_standard") or "").strip(),
        "calendar": str(session_model.get("calendar_id") or "").strip(),
        "grain": grain,
        "join_key": "event_time" if grain == "event" else "session_label",
        "projection": "exact_event"
        if grain == "event"
        else "last_accepted_equity_per_session",
        "periods_per_year": int(periods_per_year),
    }


def build_metrics_parquet_request(
    source_path: str,
    *,
    time_unit: int,
    risk_free_rate: float,
    time_contract_source: Mapping[str, Any] | None,
    benchmark_parquet_path: str | None = None,
    benchmark_symbol: str | None = None,
    workflow_profile: str | None = None,
) -> dict[str, Any]:
    """Build the one canonical Python-to-Rust metrics request."""

    request: dict[str, Any] = {
        "parquet_path": str(Path(source_path).resolve()),
        "time_unit": int(time_unit),
        "risk_free_rate": float(risk_free_rate),
        "time_contract": build_metrics_time_contract(
            time_contract_source, periods_per_year=int(time_unit)
        ),
    }
    if benchmark_parquet_path:
        request["benchmark_parquet_path"] = str(Path(benchmark_parquet_path).resolve())
        request["benchmark_symbol"] = str(benchmark_symbol or "")
    if workflow_profile:
        request["workflow_profile"] = str(workflow_profile)
    return request


def export_metrics_artifacts(
    source_path: str,
    *,
    time_unit: int,
    risk_free_rate: float,
    time_contract_source: Mapping[str, Any] | None,
    benchmark_parquet_path: str | None = None,
    benchmark_symbol: str | None = None,
) -> Dict[str, str]:
    source = Path(source_path).resolve()
    request = build_metrics_parquet_request(
        str(source),
        time_unit=time_unit,
        risk_free_rate=risk_free_rate,
        time_contract_source=time_contract_source,
        benchmark_parquet_path=benchmark_parquet_path,
        benchmark_symbol=benchmark_symbol,
    )
    preflight = run_metrics_parquet_preflight_via_cli(request, timeout=60)
    if not isinstance(preflight, dict):
        raise MetricsPreflightError(
            "metrics_preflight.invalid_response", "Rust preflight returned a non-object"
        )
    if preflight.get("status") != "compatible":
        raise MetricsPreflightError(
            str(preflight.get("error_code") or "metrics_preflight.rejected"),
            str(preflight.get("cause") or "metrics preflight rejected the request"),
        )
    summary = run_metrics_parquet_via_cli(
        request,
        timeout=60,
    )
    metrics, enriched_rows = summary.get("metrics"), summary.get("enriched_rows")
    if not isinstance(metrics, list) or not isinstance(enriched_rows, list):
        raise RuntimeError("Rust metrics_parquet returned an invalid contract")
    annualization = summary.get("annualization")
    if not isinstance(annualization, dict):
        raise RuntimeError("Rust metrics_parquet returned no annualization contract")
    output_dir = source.parent.parent / "metricstracker"
    output_dir.mkdir(parents=True, exist_ok=True)
    stem = bounded_filename_stem(source.stem, max_length=96, fallback="metrics")
    metadata_path = output_dir / f"{stem}_metadata.json"
    parquet_path = output_dir / f"{stem}_metrics.parquet"
    metadata_rows = [
        {
            **row,
            "Annualization": annualization,
            "Metrics_kernel": "rust_metrics_parquet_v1",
        }
        for row in metrics
        if isinstance(row, dict)
    ]
    metadata_path.write_text(
        json.dumps(metadata_rows, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    source_frame = pd.read_parquet(source)
    columns = [
        name
        for name in ["Time", "Session_label", "Equity_value", "Backtest_id"]
        if name in source_frame
    ]
    output = source_frame[columns].copy()
    enriched = pd.DataFrame(enriched_rows).sort_values("row_index")
    if len(enriched) != len(output):
        raise RuntimeError("Rust metrics_parquet enrichment row count mismatch")
    for name in ["BAH_Equity", "BAH_Return", "Drawdown", "BAH_Drawdown"]:
        if name in enriched:
            output[name] = pd.to_numeric(enriched[name], errors="coerce").to_numpy()
    metadata = {
        key: value
        for key, value in (pq.read_schema(source).metadata or {}).items()
        if key != b"batch_metadata"
    }
    table = pa.Table.from_pandas(output, preserve_index=False).replace_schema_metadata(
        metadata
    )
    pq.write_table(table, parquet_path)
    return {"parquet_path": str(parquet_path), "metadata_path": str(metadata_path)}
