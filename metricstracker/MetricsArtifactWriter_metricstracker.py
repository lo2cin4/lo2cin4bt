"""Persist canonical Rust metrics results without recomputing in Python."""

from __future__ import annotations

import json
import hashlib
import math
from pathlib import Path
from typing import Any, Dict, Mapping

import pyarrow.parquet as pq

from runtime_transport.rust_core_bridge import (
    run_metrics_parquet_preflight_via_cli,
    run_metrics_parquet_files_via_cli,
)
from utils.filename_utils import bounded_filename_stem
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes
from runtime_transport.file_workload_budget import file_operation_timeout


def _perpetual_closed_cycle_scalars(native: Mapping[str, Any]) -> Dict[str, Any]:
    """Validate the saved Rust ratio; never substitute fill or legacy counters."""
    trade = (native.get('summary') or {}).get('trade_summary') or {}
    key = 'completed_cycle_win_rate'
    fields = (key, key + '_reason', key + '_definition')
    if not any(field in trade for field in fields):
        return {'Closed_cycle_count': None, 'Closed_cycle_win_rate': None,
                'Closed_cycle_win_rate_reason': 'not_generated'}
    if not all(field in trade for field in fields) or trade[key + '_definition'] != 'positive_net_realized_atoms_over_all_completed_cycles.v1':
        raise ValueError('perpetual_metrics: closed cycle definition/shape differs')
    value, reason = trade[key], trade[key + '_reason']
    count, wins = trade.get('completed_count'), trade.get('winning_count')
    if trade.get('available') is not True:
        if value is not None or reason != 'original_account_receipt_projection_unavailable':
            raise ValueError('perpetual_metrics: unavailable closed cycle ratio differs')
        count = None
    else:
        if (type(count) is not int or type(wins) is not int or count < 0 or not 0 <= wins <= count):
            raise ValueError('perpetual_metrics: closed cycle counters differ')
        if count == 0:
            if value is not None or reason != 'no_completed_cycles':
                raise ValueError('perpetual_metrics: empty closed cycle ratio differs')
        elif (isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value)
              or not 0 <= value <= 1 or reason is not None
              or not math.isclose(value, wins / count, rel_tol=1e-12, abs_tol=1e-15)):
            raise ValueError('perpetual_metrics: closed cycle ratio differs')
    return {'Closed_cycle_count': count, 'Closed_cycle_win_rate': value,
            'Closed_cycle_win_rate_reason': reason}


def _perpetual_ranking_scalars(native: Mapping[str, Any]) -> Dict[str, Any]:
    """Validate and copy sole-producer scalars; never calculate finance here."""
    summary = native.get('summary') or {}
    trade = summary.get('trade_summary') or {}
    performance = summary.get('performance') or {}

    def scalar(source, key, definition, reasons, *, nonnegative=False):
        fields = (key, key + '_reason', key + '_definition')
        if not any(field in source for field in fields):
            return None, 'not_generated'
        if not all(field in source for field in fields) or source[key + '_definition'] != definition:
            raise ValueError('perpetual_metrics: ranking scalar definition/shape differs')
        value, reason = source[key], source[key + '_reason']
        if value is None:
            if reason not in reasons:
                raise ValueError('perpetual_metrics: missing ranking scalar reason differs')
        elif (isinstance(value, bool) or not isinstance(value, (int, float))
              or not math.isfinite(value) or (nonnegative and value < 0) or reason is not None):
            raise ValueError('perpetual_metrics: ranking scalar must be finite with null reason')
        return value, reason

    profit, profit_reason = scalar(trade, 'profit_factor', 'completed_cycle_net_realized_atoms.v1',
        {'no_completed_cycles', 'no_losing_pnl', 'original_account_receipt_projection_unavailable'}, nonnegative=True)
    if trade.get('available') is not True and profit is not None:
        raise ValueError('perpetual_metrics: unavailable cycle projection has profit factor')
    recovery, recovery_reason = scalar(performance, 'Observed_recovery_factor',
        'full_valuation_simple_return_over_abs_max_negative_drawdown.v1',
        {'no_negative_drawdown', 'non_positive_opening_equity'})
    return {'Profit_factor': profit, 'Profit_factor_reason': profit_reason,
            'Recovery_factor': recovery, 'Recovery_factor_reason': recovery_reason,
            'Ranking_scalar_definitions': {
                'Profit_factor': trade.get('profit_factor_definition'),
                'Recovery_factor': performance.get('Observed_recovery_factor_definition')}}


def export_perpetual_metrics_artifacts(
    result, report, canonical_bundle: Dict[str, Any],
    *, time_unit: int, risk_free_rate: float, benchmark_parquet_path: str | None = None,
) -> Dict[str, str]:
    """One canonical metrics export, preserving each sole-producer NAV and metrics."""
    from backtester.PerpetualResult_backtester import publication_artifacts
    results = result if isinstance(result, list) else [result]
    reports = report if isinstance(report, list) else [report]
    if not results or len(results) != len(reports):
        raise ValueError('perpetual_metrics: complete candidate reports required')
    sources, metadata, owners = [], [], set()
    for native, validation in zip(results, reports, strict=True):
        performance = native.get('summary', {}).get('performance')
        if not isinstance(performance, dict) or performance.get('periods_per_year') != time_unit or performance.get('risk_free_rate_annual') != risk_free_rate:
            raise ValueError('perpetual_metrics: native performance/configuration differs')
        owner = native['candidate_id']
        if owner in owners:
            raise ValueError('perpetual_metrics: duplicate candidate identity')
        owners.add(owner)
        summary_only = native.get('result_materialization') == 'summary_only'
        native_path = next((Path(path).resolve() for path in canonical_bundle.get('artifact_paths', [])
            if Path(path).name == 'perpetual_backtest_result.v1.json'
            and json.loads(Path(io_path(path)).read_text(encoding='utf-8')).get('candidate_id') == owner), None) if summary_only else None
        if summary_only and native_path is None:
            raise ValueError('perpetual_metrics: canonical Summary source missing')
        source = native_path if summary_only else Path(native['artifacts']['execution_equity_curve']['path']).resolve()
        matches = [row for row in canonical_bundle.get('candidates', []) if row.get('strategy_id') == owner]
        paths = (matches[0].get('table_paths') or canonical_bundle.get('bundle_paths', {})) if len(matches) == 1 else {}
        if (len(matches) != 1 or validation.get('result_hash') not in canonical_bundle.get('result_hashes', [])
                or matches[0].get('run_validation', {}).get('result_validation', {}).get('result_hash') != validation.get('result_hash')
                or (not summary_only and Path(paths.get('execution_equity_curve', '')).resolve() != source)):
            raise ValueError('perpetual_metrics: canonical result ownership differs')
        publication_artifacts(native, validation, source.parent.parent)
        sources.append(source)
        metadata.append({**performance, **_perpetual_ranking_scalars(native), **_perpetual_closed_cycle_scalars(native), 'Backtest_id': owner, 'result_type': 'usdt_perpetual',
            'Metrics_kernel': 'rust_perpetual_nav_performance.v1', 'Native_result_hash': validation['result_hash'],
            'Native_result_path': str(source.parent / 'perpetual_backtest_result.v1.json'),
            'Perpetual_performance': performance, 'Trade_count': None,
            'Benchmark_available': False,
            'Benchmark_unavailable_reason': ('independent_benchmark_projection_not_supported'
                if benchmark_parquet_path else 'not_requested'),
            'Fill_count': native['summary']['actual_fills'], 'Closed_trade_statistics_available': native['summary'].get('closed_trade_statistics_available', False),
            'Result_materialization': native.get('result_materialization', 'full')})
    if owners != {row.get('strategy_id') for row in canonical_bundle.get('candidates', [])}:
        raise ValueError('perpetual_metrics: incomplete canonical candidate coverage')
    owner_root = sources[0].parent.parent
    if any(source.parent.parent != owner_root for source in sources):
        raise ValueError('perpetual_metrics: mixed native output owners')
    output_dir = owner_root / 'metricstracker'
    stem_source = sources[0].parent.name if len(sources) == 1 else owner_root.name
    stem = bounded_filename_stem(stem_source, max_length=96, fallback='perpetual')
    parquet_path = output_dir / (stem + '_metrics.parquet')
    metadata_path = output_dir / (stem + '_metadata.json')
    if Path(io_path(parquet_path)).exists() or Path(io_path(metadata_path)).exists():
        raise FileExistsError('perpetual_metrics: output already exists')
    if all(native.get('result_materialization') == 'summary_only' for native in results):
        Path(io_path(output_dir)).mkdir(parents=True, exist_ok=True)
        with open(io_path(metadata_path), 'x', encoding='utf-8') as stream:
            json.dump(metadata, stream, ensure_ascii=False, indent=2, allow_nan=False)
        return {'parquet_path': None, 'metadata_path': str(metadata_path)}
    # Schema agreement is checked for every source before any output is created.
    schema = pq.ParquetFile(io_path(sources[0])).schema_arrow
    if any(not pq.ParquetFile(io_path(source)).schema_arrow.equals(schema) for source in sources[1:]):
        raise ValueError('perpetual_metrics: native table schemas differ')
    Path(io_path(output_dir)).mkdir(parents=True, exist_ok=True)
    with open(io_path(parquet_path), 'xb') as stream:
        if len(sources) == 1:
            stream.write(io_read_bytes(sources[0]))
        else:
            with pq.ParquetWriter(stream, schema, compression='zstd') as sink:
                for source in sources:
                    for batch in pq.ParquetFile(io_path(source)).iter_batches(batch_size=16_384):
                        sink.write_batch(batch)
    with open(io_path(metadata_path), 'x', encoding='utf-8') as stream:
        json.dump(metadata, stream, ensure_ascii=False, indent=2, allow_nan=False)
    return {'parquet_path': str(parquet_path), 'metadata_path': str(metadata_path)}


def export_cash_metrics_artifacts(performance, report, valuation, *, time_unit, risk_free_rate):
    """Publish verified native cash NAV/metrics; Python performs no finance."""
    if (report.get("status") != "valid" or performance.get("result_hash") != report.get("result_hash")
        or performance.get("candidate_id") != valuation.strategy_id
        or performance.get("request_hash") != valuation.request_hash
        or performance.get("source_content_hash") != valuation.source_content_hash
        or performance.get("nav_source_sha256") != valuation.artifacts["valuation_series"]["sha256"]
        or performance.get("time_unit") != time_unit or performance.get("risk_free_rate") != risk_free_rate):
        raise ValueError("cash metrics require matching native validation, NAV and configuration")
    native_path = Path(performance["metrics"]["Native_result_path"])
    if json.loads(io_read_bytes(native_path)) != performance:
        raise ValueError("cash native performance source differs")
    source = Path(performance["equity_curve"]["path"])
    source_bytes = io_read_bytes(source)
    if hashlib.sha256(source_bytes).hexdigest() != performance["equity_curve"]["sha256"]:
        raise ValueError("cash native NAV projection hash differs")
    if pq.ParquetFile(io_path(source)).metadata.num_rows != int(valuation.observed_mark_count) + 1:
        raise ValueError("cash native NAV projection lacks opening cash anchor")
    output_dir = source.parent.parent.parent / "metricstracker"
    output_dir.mkdir(parents=True, exist_ok=True)
    stem = bounded_filename_stem(performance["candidate_id"], max_length=96, fallback="cash")
    parquet_path = output_dir / (stem + "_metrics.parquet")
    metadata_path = output_dir / (stem + "_metadata.json")
    with open(io_path(parquet_path), "xb") as stream:
        stream.write(source_bytes)
    metadata = {**performance["metrics"], "result_type":"cash_spot", "Currency":performance["currency"],
        "Money_scale":performance["money_scale"], "Projection_policy":performance["projection_policy"]}
    with open(io_path(metadata_path), "x", encoding="utf-8") as stream:
        json.dump([metadata], stream, ensure_ascii=False, indent=2, allow_nan=False)
    return {"parquet_path":str(parquet_path), "metadata_path":str(metadata_path)}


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
    output_dir = source.parent.parent / "metricstracker"
    stem = bounded_filename_stem(source.stem, max_length=96, fallback="metrics")
    metadata_path = output_dir / f"{stem}_metadata.json"
    parquet_path = output_dir / f"{stem}_metrics.parquet"
    source_rows = preflight.get("source_rows")
    if type(source_rows) is not int or source_rows <= 0:
        raise ValueError("metrics file preflight row count is invalid")
    # Budget scales with validated workload; all financial work stays in Rust.
    operation_timeout = file_operation_timeout(source_rows, 60, 5)
    summary = run_metrics_parquet_files_via_cli(
        {"metrics": request, "parquet_filename": parquet_path.name,
         "metadata_filename": metadata_path.name},
        timeout=operation_timeout,
    )
    if not isinstance(summary, dict) or summary.get("schema_version") != "metrics_files.v1":
        raise ValueError("metrics file response contract is invalid")
    def normalized(path):
        return Path(io_path(Path(path))).resolve()
    def digest(path):
        with Path(io_path(path)).open("rb") as handle:
            return "sha256:" + hashlib.file_digest(handle, "sha256").hexdigest()
    for key, expected in (("source_path", source), ("parquet_path", parquet_path), ("metadata_path", metadata_path)):
        if not isinstance(summary.get(key), str) or normalized(summary[key]) != normalized(expected):
            raise ValueError("metrics file path ownership differs")
    for path, key in ((source, "source_hash"), (parquet_path, "parquet_hash"), (metadata_path, "metadata_hash")):
        if digest(path) != summary.get(key):
            raise ValueError("metrics file content hash differs")
    if summary.get("source_rows") != source_rows or pq.ParquetFile(io_path(parquet_path)).metadata.num_rows != source_rows:
        raise ValueError("metrics file row count differs")
    metadata_rows = json.loads(io_read_bytes(metadata_path))
    if not isinstance(metadata_rows, list) or len(metadata_rows) != summary.get("candidate_count") or not metadata_rows:
        raise ValueError("metrics file candidate count differs")
    identities = [row.get("Backtest_id") if isinstance(row, dict) else None for row in metadata_rows]
    if any(not isinstance(value, str) or not value for value in identities) or len(set(identities)) != len(identities):
        raise ValueError("metrics file candidate identity differs")
    return {"parquet_path": str(parquet_path), "metadata_path": str(metadata_path)}
