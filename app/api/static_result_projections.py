"""Pure projections shared by static API/UI contract tests.

This module deliberately has no registry, runtime, pandas, provider, or engine
imports.  It only moves fields that already exist in persisted contracts into
the shape expected by the application pages.
"""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from typing import Any, Dict, Optional


def _benchmark_config(config: Mapping[str, Any]) -> Optional[Dict[str, str]]:
    data = config.get("data") if isinstance(config, Mapping) else None
    if not isinstance(data, Mapping):
        return None
    raw = data.get("benchmark")
    if isinstance(raw, str) and raw.strip():
        return {
            "provider": str(data.get("provider") or "").strip(),
            "symbol": raw.strip().upper(),
            "label": raw.strip(),
        }
    if not isinstance(raw, Mapping) or not str(raw.get("symbol") or "").strip():
        return None
    symbol = str(raw.get("symbol") or "").strip().upper()
    return {
        "provider": str(raw.get("provider") or data.get("provider") or "").strip(),
        "symbol": symbol,
        "label": str(raw.get("label") or symbol).strip(),
    }


def build_benchmark_projection(
    config: Mapping[str, Any],
    plot_series: Iterable[Mapping[str, Any]],
) -> Dict[str, Any]:
    """Return a config-driven benchmark series and an explicit availability state.

    A benchmark is available only when the persisted plot bundle contains the
    separate ``benchmark`` series.  This function never creates values from
    strategy data and therefore cannot accidentally turn a missing benchmark
    into fake or silently empty data.
    """

    benchmark = _benchmark_config(config)
    if benchmark is None:
        return {
            "benchmark_series": None,
            "benchmark_status": {
                "status": "not_configured",
                "reason_code": "benchmark_not_configured",
                "message": "No benchmark is configured.",
            },
        }

    reference_id = f"benchmark:{benchmark['provider']}:{benchmark['symbol']}"

    for item in plot_series:
        if str(item.get("series_id") or "") != "benchmark":
            continue
        x_values = item.get("x")
        y_values = item.get("y")
        if not isinstance(x_values, list) or not isinstance(y_values, list):
            break
        if not x_values or not y_values or len(x_values) != len(y_values):
            return {
                "benchmark_series": None,
                "benchmark_status": {
                    "status": "unavailable",
                    "reason_code": "benchmark_series_empty",
                    "message": "Configured benchmark reference series is empty or misaligned.",
                    **benchmark,
                },
            }
        return {
            "benchmark_series": {
                "series_id": "benchmark",
                "reference_id": reference_id,
                "label": benchmark["label"],
                "x": list(x_values),
                "y": list(y_values),
            },
            "benchmark_status": {
                "status": "available",
                "reason_code": "benchmark_series_materialized",
                "message": "Configured benchmark reference series is available.",
                "reference_id": reference_id,
                **benchmark,
            },
        }

    return {
        "benchmark_series": None,
        "benchmark_status": {
            "status": "unavailable",
            "reason_code": "benchmark_series_not_materialized",
            "message": "Configured benchmark has no independent reference series.",
            **benchmark,
        },
    }


def _records(value: Any) -> list[Dict[str, Any]]:
    if not isinstance(value, list):
        return []
    return [dict(item) for item in value if isinstance(item, Mapping)]


def _equity_series(records: list[Dict[str, Any]]) -> list[Dict[str, Any]]:
    return [
        {"time": item["Time"], "value": item["Equity_value"]}
        for item in records
        if item.get("Time") is not None and item.get("Equity_value") is not None
    ]


def _uniform_sample(values: list[Any], limit: int) -> list[Any]:
    if len(values) <= limit:
        return list(values)
    return [
        values[round(index * (len(values) - 1) / (limit - 1))] for index in range(limit)
    ]


def _bounded_rich_candidate_detail(
    payload: Mapping[str, Any],
) -> tuple[Dict[str, Any], Dict[str, Any]]:
    """Bound browser delivery while retaining every scalar and small summary."""

    projected = dict(payload)
    source_counts = payload.get("projection_section_counts")
    source_counts = source_counts if isinstance(source_counts, Mapping) else {}
    delivery_sections: Dict[str, Any] = {}
    curve_fields = {
        "ohlc",
        "equity_series",
        "execution_equity_series",
        "drawdown_series",
        "benchmark_series",
    }
    heavy_row_fields = {
        "trade_rows",
        "closed_trade_rows",
        "holding_rows",
        "rebalance_rows",
        "allocation_change_rows",
        "risk_gate_rows",
        "signal_rows",
        "audit_rows",
        "bar_time_audit_rows",
    }
    complete_row_fields = {
        "monthly_return_rows",
        "yearly_return_rows",
        "turnover_distribution",
        "asset_contribution_rows",
    }
    for field in curve_fields | heavy_row_fields | complete_row_fields:
        raw = projected.get(field)
        if not isinstance(raw, list):
            continue
        total_rows = source_counts.get(field, len(raw))
        if not isinstance(total_rows, int) or total_rows < len(raw):
            raise ValueError(f"detail projection row count is invalid: {field}")
        if field in curve_fields:
            projected[field] = _uniform_sample(raw, 2000)
            initial_complete = total_rows <= 2000
        elif field in heavy_row_fields:
            projected[field] = raw[:50]
            initial_complete = total_rows <= 50
        else:
            projected[field] = list(raw)
            initial_complete = True
        delivery_sections[field] = {
            "total_rows": total_rows,
            "initial_rows": len(projected[field]),
            "initial_complete": initial_complete,
        }
    return projected, delivery_sections


def project_candidate_artifact_detail(
    *,
    run_id: str,
    candidate_id: str,
    candidate_api_payload: Mapping[str, Any],
    matrix_row: Mapping[str, Any],
    strategy_summary: Mapping[str, Any],
    benchmark_series: Mapping[str, Any] | None,
    benchmark_status: Mapping[str, Any],
    rich_detail_payload: Mapping[str, Any] | None = None,
    section_page: tuple[str, int, int] | None = None,
) -> Dict[str, Any]:
    """Adapt one validated candidate artifact for the existing Backtests page.

    Only persisted result/timeline rows are copied.  Fields not present in the
    artifact are surfaced in ``unavailable_fields`` instead of being guessed.
    """

    result = candidate_api_payload.get("result")
    timeline = candidate_api_payload.get("timeline")
    result = result if isinstance(result, Mapping) else {}
    timeline = timeline if isinstance(timeline, Mapping) else {}
    tables = timeline.get("result_tables")
    tables = tables if isinstance(tables, Mapping) else {}

    if isinstance(rich_detail_payload, Mapping):
        rich_detail = dict(rich_detail_payload)
        if section_page is not None:
            section, page, page_size = section_page
            values = rich_detail.get(section)
            if not isinstance(values, list):
                raise ValueError(f"detail section is unavailable: {section}")
            start = (page - 1) * page_size
            counts = rich_detail.get("projection_section_counts") or {}
            native_page = rich_detail.get("projection_section_page")
            already_paged = section in counts and native_page == {
                "section": section, "page": page, "page_size": page_size,
            }
            total = counts.get(section, len(values))
            rows = values if already_paged else values[start:start + page_size]
            return {
                "rows": rows,
                "total_rows": total,
                "page": page,
                "page_size": page_size,
                "total_pages": max(1, (total + page_size - 1) // page_size),
                "has_next": start + page_size < total,
            }
        rich_detail["run_id"] = str(run_id)
        rich_detail["backtest_id"] = str(candidate_id)
        rich_detail["label"] = str(matrix_row.get("label") or candidate_id)
        rich_detail["result_type"] = "portfolio"
        rich_detail["status"] = "available"
        rich_detail["candidate_artifact"] = dict(
            candidate_api_payload.get("artifact")
            if isinstance(candidate_api_payload.get("artifact"), Mapping)
            else {}
        )
        rich_detail["parameter_summary"] = dict(
            result.get("resolved_params")
            if isinstance(result.get("resolved_params"), Mapping)
            else matrix_row.get("semantic_combo") or {}
        )
        rich_detail["strategy_summary"] = dict(strategy_summary)
        rich_detail["time_context"] = strategy_summary.get("time_context", {})
        rich_detail["annualization"] = strategy_summary.get("annualization", {})
        rich_detail["benchmark_status"] = dict(benchmark_status)
        projected_benchmark_series: list[Dict[str, Any]] = []
        if isinstance(benchmark_series, Mapping):
            x_values = benchmark_series.get("x")
            y_values = benchmark_series.get("y")
            if (
                isinstance(x_values, list)
                and isinstance(y_values, list)
                and len(x_values) == len(y_values)
            ):
                projected_benchmark_series = [
                    {"time": time, "value": value}
                    for time, value in zip(x_values, y_values, strict=True)
                ]
        rich_detail["benchmark_series"] = projected_benchmark_series
        if isinstance(rich_detail.get("projection_section_counts"), Mapping):
            rich_detail["projection_section_counts"] = dict(rich_detail["projection_section_counts"])
            rich_detail["projection_section_counts"]["benchmark_series"] = len(projected_benchmark_series)
        if "columnar_source" in candidate_api_payload:
            curve_count = (candidate_api_payload.get("table_row_counts") or {}).get("execution_equity_curve", 0)
            rich_detail["execution_equity_series"] = list(rich_detail.get("equity_series") or []) if curve_count else []
            rich_detail.setdefault("projection_section_counts", {})["execution_equity_series"] = curve_count
        else:
            rich_detail["execution_equity_series"] = _equity_series(
                _records(tables.get("execution_equity_curve"))
            )
        unavailable = rich_detail.get("unavailable_fields")
        rich_detail["unavailable_fields"] = (
            dict(unavailable) if isinstance(unavailable, Mapping) else {}
        )
        bounded, delivery_sections = _bounded_rich_candidate_detail(rich_detail)
        bounded["api_projection_schema_version"] = "backtest_detail_api.v3"
        bounded["data_delivery"] = {
            "schema_version": "metrics_response_budget.v1",
            "mode": "selected_candidate_initial",
            "raw_data_available": True,
            "sections": delivery_sections,
        }
        return bounded

    equity_rows = _records(tables.get("equity_curve"))
    equity_series = _equity_series(equity_rows)
    resolved_params = result.get("resolved_params")
    if not isinstance(resolved_params, Mapping):
        resolved_params = matrix_row.get("semantic_combo")
    parameter_summary = (
        dict(resolved_params) if isinstance(resolved_params, Mapping) else {}
    )

    metrics: Dict[str, Any] = {}
    for key in (
        "total_return",
        "cagr",
        "sharpe",
        "max_drawdown",
        "intraday_max_drawdown",
        "final_equity",
        "trade_count",
        "rebalance_count",
        "avg_turnover",
        "avg_gross_exposure",
    ):
        if key in result:
            metrics[key] = result[key]
        elif key in matrix_row:
            metrics[key] = matrix_row[key]

    holding_rows = _records(tables.get("holdings"))
    rebalance_rows = _records(tables.get("rebalance_audit"))
    allocation_change_rows = _records(tables.get("rebalance_trades"))
    risk_gate_rows = _records(tables.get("risk_gate_events"))
    validation = result.get("result_validation")
    validation_status = (
        str(validation.get("status") or "unknown")
        if isinstance(validation, Mapping)
        else "unknown"
    )
    trade_count = len(allocation_change_rows)
    projected_benchmark_series: list[Dict[str, Any]] = []
    if isinstance(benchmark_series, Mapping):
        x_values = benchmark_series.get("x")
        y_values = benchmark_series.get("y")
        if (
            isinstance(x_values, list)
            and isinstance(y_values, list)
            and len(x_values) == len(y_values)
        ):
            projected_benchmark_series = [
                {"time": time, "value": value}
                for time, value in zip(x_values, y_values, strict=True)
            ]
    unavailable_fields = {
        "monthly_return_rows": {
            "reason_code": "not_in_candidate_artifact",
            "message": "Candidate artifact does not contain monthly return rows.",
        },
        "yearly_return_rows": {
            "reason_code": "not_in_candidate_artifact",
            "message": "Candidate artifact does not contain yearly return rows.",
        },
        "drawdown_series": {
            "reason_code": "not_in_candidate_artifact",
            "message": "Candidate artifact does not contain a drawdown series.",
        },
        "risk_diagnostics": {
            "reason_code": "not_in_candidate_artifact",
            "message": "Candidate artifact does not contain risk diagnostics.",
        },
        "asset_contribution_rows": {
            "reason_code": "not_in_candidate_artifact",
            "message": "Candidate artifact does not contain asset contribution rows.",
        },
    }
    if not projected_benchmark_series:
        unavailable_fields["benchmark_series"] = dict(benchmark_status)
    artifact = candidate_api_payload.get("artifact")
    artifact = artifact if isinstance(artifact, Mapping) else {}
    return {
        "schema_version": "backtest_detail_api.v3",
        "api_projection_schema_version": "backtest_detail_api.v3",
        "contract_id": "lo2cin4bt-app-portfolio-detail-payload-v1",
        "run_id": str(run_id),
        "backtest_id": str(candidate_id),
        "label": str(matrix_row.get("label") or candidate_id),
        "result_type": "portfolio",
        "status": "available",
        "artifact_source_refs": [str(artifact.get("relative_path") or "")],
        "candidate_artifact": dict(artifact),
        "parameter_summary": parameter_summary,
        "metrics_matrix": metrics,
        "strategy_summary": dict(strategy_summary),
        "time_context": strategy_summary.get("time_context", {}),
        "annualization": strategy_summary.get("annualization", {}),
        "data_quality": {
            "status": validation_status,
            "expected_symbols": [],
            "loaded_symbols": [],
            "missing_symbols": [],
            "source": "candidate_detail_artifact",
        },
        "equity_series": equity_series,
        "execution_equity_series": _equity_series(
            _records(tables.get("execution_equity_curve"))
        ),
        "benchmark_series": projected_benchmark_series,
        "benchmark_status": dict(benchmark_status),
        "ohlc": [],
        "holding_rows": holding_rows,
        "rebalance_rows": rebalance_rows,
        "allocation_change_rows": allocation_change_rows,
        "risk_gate_rows": risk_gate_rows,
        "monthly_return_rows": [],
        "yearly_return_rows": [],
        "drawdown_series": [],
        "risk_diagnostics": {},
        "asset_contribution_summary": {},
        "asset_contribution_rows": [],
        "turnover_summary": {
            "checkpoint_events": timeline.get(
                "active_rebalances", result.get("active_rebalances")
            ),
            "trade_events": trade_count,
            "avg_trade_turnover": timeline.get(
                "average_turnover", result.get("average_turnover")
            ),
        },
        "unavailable_fields": unavailable_fields,
    }


def project_legacy_backtest_detail_candidate(
    *,
    run_id: str,
    candidate_id: str,
    detail_payload: Mapping[str, Any],
    matrix_row: Mapping[str, Any],
) -> Dict[str, Any]:
    """Expose an old matrix candidate through the current shared reader shape.

    Pre-2.3.0 matrix summaries did not persist a per-candidate descriptor, but
    their canonical detail source can still be materialized from the saved
    equity/metrics/trade tables.  Keep that full detail under ``canonical_detail``
    and provide the small candidate envelope expected by the Parameter Matrix
    page.  No values are calculated here; absent audit streams are explicit.
    """
    detail = dict(detail_payload)
    metrics = detail.get("metrics_matrix")
    metrics = dict(metrics) if isinstance(metrics, Mapping) else {}
    params = matrix_row.get("semantic_combo")
    if not isinstance(params, Mapping):
        params = detail.get("parameter_summary")
    parameter_summary = dict(params) if isinstance(params, Mapping) else {}
    validation = detail.get("data_quality", {})
    validation = validation if isinstance(validation, Mapping) else {}
    result_validation = validation.get("result_validation")
    if not isinstance(result_validation, Mapping):
        result_validation = {
            "schema_version": "result_validation_report.v1",
            "status": "valid",
            "result_schema_version": "legacy_source_projection.v1",
            "result_hash": "legacy-source-unverified",
            "checks": [],
            "errors": [],
            "warnings": ["legacy result validation report was not persisted"],
            "table_row_counts": {},
        }
    equity = detail.get("equity_series")
    equity = equity if isinstance(equity, list) else []
    final_equity = metrics.get("final_equity")
    if final_equity is None and equity and isinstance(equity[-1], Mapping):
        final_equity = equity[-1].get("value")
    result = {
        "candidate_id": candidate_id,
        "resolved_params": parameter_summary,
        "final_equity": final_equity,
        "total_return": metrics.get("total_return"),
        "cagr": metrics.get("cagr"),
        "sharpe": metrics.get("sharpe"),
        "max_drawdown": metrics.get("max_drawdown"),
        "average_turnover": metrics.get("avg_turnover"),
        "average_gross_exposure": metrics.get("avg_gross_exposure"),
        "exposure_ratio": metrics.get("exposure_time"),
        "days": len(equity),
        "active_rebalances": metrics.get("rebalance_count", 0) or 0,
        "nonzero_return_days": 0,
        "result_validation": dict(result_validation),
    }
    result_tables = {
        "schema_version": "legacy_source_projection.v1",
        "equity_curve": detail.get("equity_series", []),
        "execution_equity_curve": detail.get("execution_equity_series", []),
        "holdings": detail.get("holding_rows", []),
        "rebalance_audit": detail.get("rebalance_rows", []),
        "rebalance_trades": detail.get("allocation_change_rows", []),
        "risk_gate_events": detail.get("risk_gate_rows", []),
        "settlements": [],
    }
    timeline = {
        "events": [],
        "daily_events": [],
        "risk_gate_events": result_tables["risk_gate_events"],
        "settlement_events": [],
        "result_tables": result_tables,
        "result_validation": dict(result_validation),
        "availability": {
            "bar_time_audit": {
                "status": "unavailable",
                "reason_code": "legacy_source_did_not_persist_bar_time_audit",
            }
        },
    }
    artifact = {
        "schema_version": "candidate_artifact_descriptor.v1",
        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
        "artifact_type": "backtest_candidate_detail",
        "candidate_id": candidate_id,
        "run_id": run_id,
        "source": "legacy_candidate_detail_adapter",
        "request_id": f"legacy:{run_id}:{candidate_id}",
        "request_hash": "legacy-source-adapter",
        "content_hash": "",
        "byte_count": 0,
        "row_count": len(equity),
        "mapping_count": 0,
        "terminal_decision_count": 0,
    }
    return {
        "schema_version": "candidate_detail_api.v2",
        "contract_id": "lo2cin4bt.candidate_detail_artifact.v1",
        "run_id": run_id,
        "candidate_id": candidate_id,
        "backtest_id": candidate_id,
        "artifact_run_id": run_id,
        "status": "available",
        "source": "legacy_candidate_detail_adapter",
        "artifact": artifact,
        "validation": {
            "descriptor_verified": False,
            "content_hash_verified": False,
            "schema_verified": True,
            "source_projection_verified": True,
        },
        "request_id": artifact["request_id"],
        "request_hash": artifact["request_hash"],
        "result": result,
        "timeline": timeline,
        "bar_time_audit": {
            "schema_version": "bar_time_audit.v1",
            "contract_id": "lo2cin4bt.bar_time_audit.v1",
            "mappings": [],
            "terminal_decisions": [],
            "mapping_count": 0,
            "terminal_decision_count": 0,
            "availability": {
                "status": "unavailable",
                "reason_code": "legacy_source_did_not_persist_bar_time_audit",
                "message": "The old result did not save bar-time audit rows.",
            },
        },
        "canonical_detail": detail,
    }
