from __future__ import annotations

import json
import math
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd
from dataloader.market_data_bundle import MarketDataBundleV3
from backtester.EngineRequest_backtester import validate_canonical_candidate_id

from app.api.shared_chart_series import SharedChartSeriesStore
from app.api.static_result_projections import build_benchmark_projection
from app.runtime.result_package import ResultPackageError
from app.runtime.artifact_coordination import serialized_projection
from runtime_contracts.windows_path_io import io_path, is_file as io_is_file

from .run_orchestration import _RunOrchestrationMixin
from .detail_sources import (
    DETAIL_TABLES, complete_projection, finite_column, load_indexed_detail_frames,
    session_asset_input,
)


# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _DetailProjectionMixin:
    @staticmethod
    def project_candidate_detail_bundle(
        *,
        run_id: str,
        candidate_id: str,
        candidate_api_payload: Dict[str, Any],
        matrix_row: Dict[str, Any],
        strategy_summary: Dict[str, Any],
        source_hashes: List[str],
        artifact_source_refs: List[str],
        generated_at: str,
        section_page: tuple[str, int, int] | None = None,
    ) -> Dict[str, Any]:
        """Build the canonical rich view for one persisted matrix candidate.

        The strategy is not rerun.  The existing Rust detail projector receives
        only the selected candidate's immutable result rows and produces the
        same metrics, calendar summaries, drawdown diagnostics, and asset
        contribution contract used by normal backtest details.
        """

        from runtime_transport.rust_core_bridge import (
            run_backtest_detail_bundle_via_cli,
        )

        columnar_source = candidate_api_payload.get("columnar_source")
        if isinstance(columnar_source, dict):
            context = {
                "run_id": run_id, "backtest_id": candidate_id,
                "label": str(matrix_row.get("label") or candidate_id),
                "asset": "PORTFOLIO_NAV", "result_type": "portfolio",
                "time": [], "session_labels": [], "open": [], "high": [],
                "low": [], "close": [], "equity": [],
                "strategy_summary": dict(strategy_summary),
                "parameter_summary": dict(matrix_row.get("semantic_combo") or {}),
                "semantic_fields": list(matrix_row.get("semantic_fields") or []),
                "data_quality": {"status": "valid", "expected_symbols": [],
                    "loaded_symbols": [], "missing_symbols": [], "source": "candidate_detail_artifact"},
                "benchmark_label": str(strategy_summary.get("benchmark_label") or "Benchmark"),
                "metrics_matrix": _DetailProjectionMixin._detail_metrics_matrix({}, matrix_row),
                "source_hashes": list(source_hashes), "artifact_source_refs": list(artifact_source_refs),
                "generated_at": generated_at,
            }
            budget: Dict[str, Any] = {"curve_limit": 2000, "initial_row_limit": 50}
            if section_page is not None:
                section, page, page_size = section_page
                budget["section_page"] = {"section": section, "page": page, "page_size": page_size}
            payload = run_backtest_detail_bundle_via_cli({
                "context": context, "columnar_source": columnar_source, "response_budget": budget,
            }, timeout=120)
            if payload.get("schema_version") != "backtest_detail_bundle.v3":
                raise ValueError("Rust selected-candidate detail contract is invalid")
            actual = payload.get("projection_read_counts")
            declared = candidate_api_payload.get("table_row_counts") or {}
            required = set(columnar_source.get("tables") or {})
            if not isinstance(actual, dict) or set(actual) != required or any(
                type(count) is not int or count != declared.get(name)
                for name, count in actual.items()
            ):
                raise ValueError("detail projection did not read complete indexed candidate tables")
            if not isinstance(payload.get("projection_section_counts"), dict):
                raise ValueError("detail projection is missing complete output counts")
            counts = payload["projection_section_counts"]
            curve_name = "execution_equity_curve" if actual.get("execution_equity_curve") else "equity_curve"
            if any(counts.get(field) != actual[curve_name] for field in ("ohlc", "equity_series", "drawdown_series")):
                raise ValueError("detail projection lost complete curve counts")
            for source, output in {"holdings": "holding_rows", "rebalance_audit": "rebalance_rows",
                "rebalance_trades": "allocation_change_rows", "risk_gate_events": "risk_gate_rows"}.items():
                if counts.get(output) != actual.get(source):
                    raise ValueError(f"detail projection lost persisted rows: {source}")
            attribution = payload.get("projection_attribution_assets")
            assets = [str(row.get("asset")) for row in payload.get("asset_contribution_rows", [])]
            if not isinstance(attribution, list) or len(assets) != len(attribution) or set(assets) != set(attribution):
                raise ValueError("detail projection lost persisted asset attribution")
            payload["data_quality"]["trade_outcome_basis"] = (
                "portfolio_value_intervals" if any(row.get("side") == "portfolio_episode"
                    for row in payload.get("trade_rows", [])) else "closed_asset_trades"
            )
            return payload

        timeline = candidate_api_payload.get("timeline")
        timeline = timeline if isinstance(timeline, dict) else {}
        tables = timeline.get("result_tables")
        tables = tables if isinstance(tables, dict) else {}
        session_frame = pd.DataFrame(tables.get("equity_curve") or [])
        raw_equity_rows = tables.get("execution_equity_curve") or tables.get("equity_curve")
        raw_equity_rows = raw_equity_rows if isinstance(raw_equity_rows, list) else []
        equity_rows = [row for row in raw_equity_rows if isinstance(row, dict)]
        if not equity_rows:
            raise ValueError("selected candidate has no persisted equity curve")

        required = ("Time", "Equity_value")
        if any(any(row.get(key) is None for key in required) for row in equity_rows):
            raise ValueError("selected candidate equity curve is incomplete")

        equity_frame = pd.DataFrame(equity_rows)
        for name, expected in (candidate_api_payload.get("table_row_counts") or {}).items():
            if name in DETAIL_TABLES and name in tables and len(tables[name]) != expected:
                raise ValueError(f"detail calculation requires complete candidate table: {name}")

        def numeric_values(key: str) -> List[float]:
            return finite_column(equity_frame, key) if key in equity_frame else []

        contribution_columns = sorted(
            {
                str(key)
                for row in equity_rows
                for key in row
                if str(key).startswith("Contribution_")
            }
        )
        weight_columns = sorted(
            {
                str(key)
                for row in equity_rows
                for key in row
                if str(key).startswith("Weight_")
            }
        )
        metrics_matrix = _DetailProjectionMixin._detail_metrics_matrix({}, matrix_row)

        equity = numeric_values("Equity_value")
        payload = run_backtest_detail_bundle_via_cli(
            {
                "run_id": run_id,
                "backtest_id": candidate_id,
                "label": str(matrix_row.get("label") or candidate_id),
                "asset": "PORTFOLIO_NAV",
                "result_type": "portfolio",
                "time": [str(row["Time"]) for row in equity_rows],
                "session_labels": [
                    str(row.get("Session_label") or row["Time"]) for row in equity_rows
                ],
                # A portfolio has no single tradable OHLC stream.  Its NAV is
                # the canonical price-like series for detail diagnostics.
                "open": equity,
                "high": equity,
                "low": equity,
                "close": equity,
                "equity": equity,
                "benchmark_equity": [],
                "trade_action": [],
                "portfolio_returns": numeric_values("Portfolio_return"),
                "turnover": numeric_values("Turnover"),
                "trade_cost": numeric_values("Trade_cost"),
                "gross_exposure": numeric_values("Gross_exposure"),
                "selected_count": numeric_values("Selected_count"),
                "contribution_series": {
                    column.removeprefix("Contribution_"): numeric_values(column)
                    for column in contribution_columns
                },
                "weight_series": {
                    column.removeprefix("Weight_"): numeric_values(column)
                    for column in weight_columns
                },
                **session_asset_input(session_frame),
                "holding_rows": [
                    row for row in tables.get("holdings", []) if isinstance(row, dict)
                ],
                "rebalance_rows": [
                    row
                    for row in tables.get("rebalance_audit", [])
                    if isinstance(row, dict)
                ],
                "allocation_change_rows": [
                    row
                    for row in tables.get("rebalance_trades", [])
                    if isinstance(row, dict)
                ],
                "strategy_summary": dict(strategy_summary),
                "parameter_summary": dict(matrix_row.get("semantic_combo") or {}),
                "semantic_fields": list(matrix_row.get("semantic_fields") or []),
                "data_quality": {
                    "status": "valid",
                    "expected_symbols": [],
                    "loaded_symbols": [],
                    "missing_symbols": [],
                    "source": "candidate_detail_artifact",
                },
                "risk_gate_rows": [
                    row
                    for row in tables.get("risk_gate_events", [])
                    if isinstance(row, dict)
                ],
                "risk_gate_summary": {
                    "event_count": len(tables.get("risk_gate_events", [])),
                    "enabled": bool(tables.get("risk_gate_events")),
                },
                "ohlc_by_asset": {},
                "benchmark_label": str(
                    strategy_summary.get("benchmark_label") or "Benchmark"
                ),
                "metrics_matrix": metrics_matrix,
                "source_hashes": list(source_hashes),
                "artifact_source_refs": list(artifact_source_refs),
                "generated_at": generated_at,
            },
            timeout=120,
        )
        if payload.get("schema_version") != "backtest_detail_bundle.v3":
            raise ValueError("Rust selected-candidate detail contract is invalid")
        return complete_projection(
            payload, table_counts={name: len(rows) for name, rows in tables.items() if name in DETAIL_TABLES},
            attribution_assets={str(key).removeprefix("Contribution_") for key in session_frame if str(key).startswith("Contribution_")},
        )

    @serialized_projection("projection")
    def _write_backtest_chart_payloads(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        metrics_path = self._select_primary_artifact(
            artifacts, "metricstracker_parquet"
        )
        if not metrics_path:
            return rows

        canonical_path: Optional[Path] = None
        canonical_bundle: Dict[str, Any] = {}
        for candidate_path in artifacts:
            if candidate_path.suffix.lower() != ".json" or not io_is_file(candidate_path):
                continue
            candidate_payload = self._read_json_artifact(candidate_path)
            if (
                isinstance(candidate_payload, dict)
                and candidate_payload.get("schema_version")
                == "canonical_result_bundle.v1"
                and self._dict_or_empty(candidate_payload.get("validation")).get(
                    "status"
                )
                == "valid"
            ):
                canonical_path = candidate_path
                canonical_bundle = candidate_payload
                break
        if canonical_path is None:
            raise ValueError("plotter requires validated canonical_result_bundle.v1")

        import pyarrow.parquet as pq
        metrics_file = pq.ParquetFile(io_path(metrics_path))
        if metrics_file.metadata.num_rows == 0:
            return rows
        if not {"Time", "Equity_value"}.issubset(metrics_file.schema_arrow.names):
            raise ValueError("metricstracker output is missing Time or Equity_value")
        strategy_path = self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "strategy_run.json"
        strategy_config = self._read_json_artifact(strategy_path) if io_is_file(strategy_path) else {}
        execution_path = None
        execution_paths = []
        source_file = metrics_file
        registry_entry = self.registry.load_registry_entry(run_id)
        execution_bar_spec = self._dict_or_empty(registry_entry.get("execution_bar_spec"))
        perpetual_candidates = canonical_bundle.get("candidates") if canonical_bundle.get("artifact_type") == "perpetual_backtest_bundle" else None
        if execution_bar_spec.get("unit") in {"minute", "hour"} and not perpetual_candidates:
            execution_path = self._select_primary_artifact(artifacts, "portfolio_execution_equity_curve_parquet")
            if execution_path is None:
                raise ValueError("intraday plot requires portfolio_execution_equity_curve_parquet")
            source_file = pq.ParquetFile(io_path(execution_path))
            if (source_file.metadata.num_rows == 0
                    or not {"Backtest_id", "Time", "Equity_value", "Session_label"}.issubset(source_file.schema_arrow.names)):
                raise ValueError("intraday execution equity artifact is empty or incomplete")
        source_files = [source_file]
        if perpetual_candidates:
            source_files = []
            for candidate in perpetual_candidates:
                curve = Path(candidate["table_paths"]["execution_equity_curve"])
                native = self._read_json_artifact(curve.parent / "perpetual_backtest_result.v1.json")
                ref = native["artifacts"]["execution_equity_curve"]
                report = candidate["run_validation"]["result_validation"]
                if (native["candidate_id"] != candidate["strategy_id"]
                        or report["status"] != "valid"
                        or report["result_hash"] not in canonical_bundle["result_hashes"]
                        or Path(ref["path"]).resolve() != curve.resolve()
                        or self._hash_file(curve) != ref["sha256"]):
                    raise ValueError("perpetual plot native candidate/source/curve identity differs")
                parquet = pq.ParquetFile(io_path(curve))
                if (parquet.metadata.num_rows != ref["row_count"]
                        or not {"Backtest_id", "Time", "Equity_value", "Session_label"}.issubset(parquet.schema_arrow.names)):
                    raise ValueError("perpetual plot execution equity artifact is incomplete")
                source_files.append(parquet)
                execution_paths.append(curve)
            source_file = source_files[0]
        cash_candidates = canonical_bundle.get("candidates") if canonical_bundle.get("artifact_type") == "cash_spot_bundle" else None
        if cash_candidates:
            source_files = []
            for candidate in cash_candidates:
                curve = Path(candidate["table_paths"]["equity_curve"])
                performance = self._read_json_artifact(curve.parent / "cash_performance.v1.json")
                report = candidate["run_validation"]["result_validation"]
                if (performance.get("candidate_id") != candidate.get("strategy_id")
                        or performance.get("request_hash") != candidate.get("request_hash")
                        or performance.get("source_content_hash") != candidate.get("source_content_hash")
                        or performance.get("source_bundle_id") != candidate.get("source_bundle_id")
                        or performance.get("result_hash") != report.get("result_hash")
                        or report.get("status") != "valid"
                        or self._hash_file(curve).removeprefix("sha256:") != performance["equity_curve"]["sha256"]):
                    raise ValueError("cash plot native candidate/source/curve identity differs")
                source_files.append(pq.ParquetFile(io_path(curve)))
        from runtime_transport.rust_core_bridge import run_plot_bundle_via_cli
        shared_series = SharedChartSeriesStore(self.registry)
        request_base = {
            "run_id": run_id, "chart_type": "asset_curve_compare", "title": "Asset Curve Overview",
            "x_axis": "time", "y_axis": "equity",
            "source_hashes": list(canonical_bundle.get("result_hashes") or []),
            "artifact_source_refs": [str(canonical_path), str(metrics_path),
                                     *([str(execution_path)] if execution_path is not None else []),
                                     *map(str, execution_paths)],
            "generated_at": self._now_iso(),
        }
        index = None
        legend = []

        def project_chunk(item):
            return run_plot_bundle_via_cli({**request_base, "series": [item]}, timeout=60)

        def store_candidate(item, template):
            nonlocal index
            compact = shared_series.compact_plot_bundle(run_id, {**template, "series": [item]})
            if index is None:
                index = compact
            else:
                index["series"].extend(compact["series"])
            if "legend" in template:
                legend.append(item["label"])

        has_ids = "Backtest_id" in source_file.schema_arrow.names
        columns = ["Time", "Equity_value", *(["Backtest_id"] if has_ids else [])]
        current_id = None
        current_series = None
        current_template = None
        seen = set()
        for batch in (batch for source in source_files for batch in source.iter_batches(batch_size=8192, columns=columns)):
            frame = batch.to_pandas()
            frame["Equity_value"] = pd.to_numeric(frame["Equity_value"], errors="coerce")
            frame = frame.dropna(subset=["Time", "Equity_value", *(["Backtest_id"] if has_ids else [])])
            if frame.empty:
                continue
            ids = frame["Backtest_id"].astype(str).tolist() if has_ids else ["strategy"] * len(frame)
            boundaries = [0, *[i for i in range(1, len(ids)) if ids[i] != ids[i - 1]], len(ids)]
            for left, right in zip(boundaries, boundaries[1:]):
                candidate_id = ids[left]
                if current_id != candidate_id:
                    if current_series is not None:
                        store_candidate(current_series, current_template)
                    if candidate_id in seen:
                        raise ValueError("plot candidate groups must be contiguous")
                    seen.add(candidate_id)
                    current_id, current_series, current_template = candidate_id, None, None
                group = frame.iloc[left:right]
                chunk = {"series_id": candidate_id, "label": candidate_id if has_ids else "Strategy",
                         "x": [str(v) for v in group["Time"].tolist()],
                         "y": [float(v) for v in group["Equity_value"].tolist()]}
                projected = project_chunk(chunk)
                piece = projected["series"][0]
                if current_series is None:
                    current_series = {**piece, "x": list(piece["x"]), "y": list(piece["y"])}
                    current_template = projected
                else:
                    current_series["x"].extend(piece["x"])
                    current_series["y"].extend(piece["y"])
        if current_series is not None:
            store_candidate(current_series, current_template)
        if cash_candidates and seen != {candidate["strategy_id"] for candidate in cash_candidates}:
            raise ValueError("cash plot native candidate exact-set differs")
        if perpetual_candidates and seen != {candidate["strategy_id"] for candidate in perpetual_candidates}:
            raise ValueError("perpetual plot native candidate exact-set differs")
        del current_series, current_template
        if index is None:
            raise ValueError("metricstracker output has no finite strategy equity rows")
        if "BAH_Equity" in metrics_file.schema_arrow.names:
            benchmark_x, benchmark_y = [], []
            first_id = None
            finished = False
            benchmark_has_ids = "Backtest_id" in metrics_file.schema_arrow.names
            for batch in metrics_file.iter_batches(batch_size=8192, columns=["Time", "BAH_Equity", *(["Backtest_id"] if benchmark_has_ids else [])]):
                frame = batch.to_pandas()
                if benchmark_has_ids:
                    frame = frame.loc[frame["Backtest_id"].notna()]
                    if frame.empty:
                        continue
                    ids = frame["Backtest_id"].astype(str).tolist()
                    if first_id is None:
                        first_id = ids[0]
                    boundary = next((i for i, candidate in enumerate(ids) if candidate != first_id), len(ids))
                    finished = boundary < len(ids)
                    frame = frame.iloc[:boundary]
                frame = frame.dropna(subset=["Time", "BAH_Equity"])
                benchmark_x.extend(str(v) for v in frame["Time"].tolist())
                benchmark_y.extend(float(v) for v in frame["BAH_Equity"].tolist())
                if finished:
                    break
            if benchmark_x:
                benchmark = {"series_id": "benchmark", "label": "Buy and Hold", "x": benchmark_x, "y": benchmark_y}
                benchmark = build_benchmark_projection(strategy_config, [benchmark])["benchmark_series"] or benchmark
                benchmark_x, benchmark_y = benchmark["x"], benchmark["y"]
                template = None
                for left in range(0, len(benchmark_x), 8192):
                    chunk = {**benchmark, "x": benchmark["x"][left:left + 8192], "y": benchmark["y"][left:left + 8192]}
                    template = project_chunk(chunk)
                    piece = template["series"][0]
                    benchmark_x[left:left + 8192] = piece["x"]
                    benchmark_y[left:left + 8192] = piece["y"]
                projected_series = {**piece, "x": benchmark_x, "y": benchmark_y}
                store_candidate(projected_series, template)
        if "legend" in index["payload"]:
            index["payload"]["legend"] = legend

        chart_path = (
            self.registry.build_run_paths(run_id)["chart_payload_dir"]
            / "asset_curve_compare.json"
        )
        shared_series.write_json(chart_path, index)
        rows.append(
            {
                "artifact_type": "chart_payload",
                "path": str(chart_path),
                "required_by_pages": ["backtest_explorer", "metrics_explorer"],
                "status": "ready",
                "generated_at": self._now_iso(),
                "content_contract": "chart-payload-v1",
                "source_stage": "app_export",
                "optional": True,
                "notes": "Projected by Rust from validated result and metrics contracts.",
            }
        )
        return rows

    @serialized_projection("projection")
    def _write_wfa_chart_payloads(
        self,
        run_id: str,
        artifacts: List[Path],
    ) -> List[Dict[str, Any]]:
        rows: List[Dict[str, Any]] = []
        primary_wfa = self._select_primary_artifact(artifacts, "wfa_parquet")
        if not primary_wfa:
            return rows
        df = pd.read_parquet(primary_wfa)
        if df.empty or "window_id" not in df.columns:
            return rows

        available = [col for col in ["oos_calmar", "oos_sharpe", "oos_total_return"] if col in df.columns]
        if not available:
            return rows
        metric_col = None
        for col in available:
            values = pd.to_numeric(df[col], errors="coerce")
            if not values.isna().any() and np.isfinite(values.to_numpy()).all():
                metric_col = col
                break
        if metric_col is None:
            raise ValueError("WFA chart metrics contain missing or non-finite values")
        grouped = df.groupby("window_id", as_index=False)[metric_col].mean()
        metric_values = pd.to_numeric(grouped[metric_col], errors="coerce")
        if (
            metric_values.isna().any()
            or not np.isfinite(metric_values.to_numpy()).all()
        ):
            raise ValueError(
                f"WFA chart metric contains missing or non-finite values: {metric_col}"
            )
        from runtime_transport.rust_core_bridge import run_plot_bundle_via_cli

        payload = run_plot_bundle_via_cli(
            {
                "run_id": run_id,
                "chart_type": "wfa_window_metric",
                "title": f"WFA {metric_col} by window",
                "series": [
                    {
                        "series_id": metric_col,
                        "label": metric_col,
                        "x": grouped["window_id"].astype(str).tolist(),
                        "y": [float(v) for v in metric_values.tolist()],
                    }
                ],
                "x_axis": "window_id",
                "y_axis": metric_col,
                "source_hashes": [self._hash_file(primary_wfa).removeprefix("sha256:")],
                "artifact_source_refs": [str(primary_wfa)],
                "generated_at": self._now_iso(),
            },
            timeout=60,
        )
        chart_path = (
            self.registry.build_run_paths(run_id)["chart_payload_dir"]
            / "wfa_window_metric.json"
        )
        chart_path.write_text(
            json.dumps(payload, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        rows.append(
            {
                "artifact_type": "chart_payload",
                "path": str(chart_path),
                "required_by_pages": ["wfa_studio"],
                "status": "ready",
                "generated_at": self._now_iso(),
                "content_contract": "chart-payload-v1",
                "source_stage": "app_export",
                "optional": True,
                "notes": "Projected by Rust from the immutable WFA output.",
            }
        )
        return rows

    @serialized_projection("projection")
    def _write_backtest_detail_payloads(
        self,
        run_id: str,
        artifacts: List[Path],
        *,
        target_backtest_id: Optional[str] = None,
        verify_source: Any = None,
        versioned: bool = False,
    ) -> List[Dict[str, Any]]:
        backtest_path = self._select_primary_artifact(artifacts, "backtester_parquet")
        portfolio_mode = backtest_path is None
        if portfolio_mode:
            backtest_path = self._portfolio_detail_equity_artifact(run_id, artifacts)
        metrics_path = self._select_primary_artifact(
            artifacts, "metricstracker_parquet"
        )
        if backtest_path is None or metrics_path is None:
            return []

        canonical_path: Optional[Path] = None
        canonical_bundle: Dict[str, Any] = {}
        for candidate_path in artifacts:
            if candidate_path.suffix.lower() != ".json" or not io_is_file(candidate_path):
                continue
            payload = self._read_json_artifact(candidate_path)
            if (
                isinstance(payload, dict)
                and payload.get("schema_version") == "canonical_result_bundle.v1"
                and self._dict_or_empty(payload.get("validation")).get("status")
                == "valid"
            ):
                canonical_path = candidate_path
                canonical_bundle = payload
                break
        if canonical_path is None:
            raise ValueError(
                "backtest detail requires validated canonical_result_bundle.v1"
            )

        backtest = pd.read_parquet(io_path(backtest_path))
        metrics = pd.read_parquet(io_path(metrics_path))
        required_backtest = (
            {"Backtest_id", "Time", "Equity_value"}
            if portfolio_mode
            else {"Backtest_id", "Time", "Close"}
        )
        required_metrics = {"Backtest_id", "Time", "Session_label", "Equity_value"}
        if not required_backtest.issubset(
            backtest.columns
        ) or not required_metrics.issubset(metrics.columns):
            raise ValueError("backtest detail source columns are incomplete")
        metadata_path = self._select_primary_artifact(
            artifacts, "metricstracker_metadata"
        )
        if metadata_path is None:
            raise ValueError("backtest detail requires metricstracker metadata")
        metadata_rows = self._read_json_artifact(metadata_path)
        if not isinstance(metadata_rows, list):
            raise ValueError(
                "metricstracker metadata artifact must contain a JSON array"
            )
        metadata_by_id: Dict[str, Dict[str, Any]] = {}
        for item in metadata_rows:
            if not isinstance(item, dict):
                raise ValueError("metricstracker metadata rows must be JSON objects")
            metadata_backtest_id = validate_canonical_candidate_id(
                item.get("Backtest_id")
            )
            if metadata_backtest_id in metadata_by_id:
                raise ValueError(
                    f"duplicate metricstracker metadata Backtest_id: {metadata_backtest_id}"
                )
            metadata_by_id[metadata_backtest_id] = item
        holdings = self._read_optional_parquet(
            self._select_primary_artifact(artifacts, "portfolio_holdings_parquet")
        )
        rebalance_audit = self._read_optional_parquet(
            self._select_primary_artifact(
                artifacts, "portfolio_rebalance_audit_parquet"
            )
        )
        rebalance_trades = self._read_optional_parquet(
            self._select_primary_artifact(
                artifacts, "portfolio_rebalance_trades_parquet"
            )
        )
        matrix_path = self._select_primary_artifact(
            artifacts, "portfolio_matrix_summary_json"
        )
        matrix_summary = (
            self._read_json_artifact(matrix_path) if matrix_path is not None else {}
        )
        matrix_by_id: Dict[str, Dict[str, Any]] = {}
        for item in self._dict_or_empty(matrix_summary).get("rows", []):
            if not isinstance(item, dict):
                raise ValueError("portfolio matrix summary rows must be JSON objects")
            matrix_backtest_id = validate_canonical_candidate_id(
                item.get("backtest_id")
            )
            matrix_strategy_id = validate_canonical_candidate_id(
                item.get("strategy_id")
            )
            if matrix_backtest_id != matrix_strategy_id:
                raise ValueError(
                    "portfolio matrix strategy_id does not match backtest_id"
                )
            if matrix_backtest_id in matrix_by_id:
                raise ValueError(
                    f"duplicate portfolio matrix backtest_id: {matrix_backtest_id}"
                )
            matrix_by_id[matrix_backtest_id] = item
        strategy_path = (
            self.registry.build_run_paths(run_id)["snapshot_dir"] / "strategy_run.json"
        )
        strategy_config = (
            self._read_json_artifact(strategy_path) if io_is_file(strategy_path) else {}
        )
        market_frames = self._detail_market_frames(run_id)
        source_hashes = list(canonical_bundle.get("result_hashes") or [])
        from runtime_transport.rust_core_bridge import (
            run_backtest_detail_bundle_via_cli,
        )

        rows: List[Dict[str, Any]] = []
        metric_backtest_ids = {
            validate_canonical_candidate_id(value)
            for value in metrics["Backtest_id"].dropna().astype(str).unique()
        }
        detail_backtest_ids = {
            validate_canonical_candidate_id(value)
            for value in backtest["Backtest_id"].dropna().astype(str).unique()
        }
        if metric_backtest_ids != detail_backtest_ids:
            raise ValueError(
                "backtest detail and metricstracker Backtest_id coverage do not match"
            )
        if set(metadata_by_id) != metric_backtest_ids:
            raise ValueError(
                "metricstracker metadata Backtest_id coverage does not match metrics"
            )
        if matrix_by_id and not metric_backtest_ids.issubset(matrix_by_id):
            raise ValueError(
                "metricstracker Backtest_id coverage is not contained in the "
                "portfolio matrix"
            )
        if target_backtest_id is not None:
            target_backtest_id = validate_canonical_candidate_id(target_backtest_id)
        for backtest_id, metric_group in metrics.groupby("Backtest_id", sort=False):
            if target_backtest_id is not None and str(backtest_id) != str(
                target_backtest_id
            ):
                continue
            detail_group = backtest[
                backtest["Backtest_id"].astype(str) == str(backtest_id)
            ].copy()
            indexed_frames: Dict[str, pd.DataFrame] = {}
            indexed_sources: List[Path] = []
            shared_metadata = self._dict_or_empty(matrix_summary).get("shared_artifact_metadata")
            if portfolio_mode and isinstance(shared_metadata, dict):
                indexed_frames, indexed_sources = load_indexed_detail_frames(
                    shared_metadata,
                    managed_root=self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "managed_artifacts",
                    candidate_id=str(backtest_id), verify_path=verify_source,
                )
                source_name = "execution_equity_curve" if "execution_equity_curve" in indexed_frames else "equity_curve"
                detail_group = indexed_frames[source_name].copy()
            if detail_group.empty:
                continue
            if portfolio_mode:
                nav = pd.to_numeric(detail_group["Equity_value"], errors="coerce")
                for column in ("Open", "High", "Low", "Close"):
                    detail_group[column] = nav
                detail_group["Trading_instrument"] = "PORTFOLIO_NAV"
            metric_group = metric_group.copy()
            (
                detail_group["__time_key"],
                metric_group["__time_key"],
            ) = self._detail_alignment_keys(detail_group, metric_group)
            raw_columns = [
                "__time_key",
                "Time",
                "Open",
                "High",
                "Low",
                "Close",
                "Trade_action",
                "Trading_instrument",
            ]
            if portfolio_mode:
                raw_columns.extend(
                    column
                    for column in detail_group.columns
                    if column
                    in {"Portfolio_return", "Turnover", "Trade_cost", "Gross_exposure", "Selected_count"}
                    or str(column).startswith(("Contribution_", "Weight_"))
                )
            raw_columns = [
                column for column in raw_columns if column in detail_group.columns
            ]
            metric_columns = ["__time_key", "Session_label", "Equity_value"]
            if "BAH_Equity" in metric_group.columns:
                metric_columns.append("BAH_Equity")
            joined = detail_group[raw_columns].merge(
                metric_group[metric_columns], on="__time_key", how="inner", validate="one_to_one"
            )
            if joined.empty or len(joined) != len(detail_group) or len(joined) != len(metric_group):
                raise ValueError(
                    f"backtest detail time alignment failed for {backtest_id}"
                )
            close = pd.to_numeric(joined["Close"], errors="coerce")
            for column in ["Open", "High", "Low"]:
                if column not in joined.columns:
                    joined[column] = close
                else:
                    joined[column] = pd.to_numeric(joined[column], errors="coerce")
            joined["Close"] = close
            joined["Equity_value"] = pd.to_numeric(
                joined["Equity_value"], errors="coerce"
            )
            numeric_required = ["Open", "High", "Low", "Close", "Equity_value"]
            if "BAH_Equity" in joined.columns:
                joined["BAH_Equity"] = pd.to_numeric(
                    joined["BAH_Equity"], errors="coerce"
                )
                if joined["BAH_Equity"].notna().any():
                    numeric_required.append("BAH_Equity")
                else:
                    joined = joined.drop(columns=["BAH_Equity"])
            if joined[numeric_required].isna().any().any() or not np.isfinite(joined[numeric_required].to_numpy()).all():
                raise ValueError(
                    f"backtest detail contains non-finite source rows for {backtest_id}"
                )
            asset = (
                str(joined["Trading_instrument"].dropna().iloc[0])
                if "Trading_instrument" in joined.columns
                and not joined["Trading_instrument"].dropna().empty
                else str(backtest_id)
            )
            raw_metrics = metadata_by_id.get(str(backtest_id), {})
            candidate_holdings = self._candidate_rows(holdings, backtest_id)
            candidate_rebalances = self._candidate_rows(rebalance_audit, backtest_id)
            candidate_trades = self._candidate_rows(rebalance_trades, backtest_id)
            if indexed_frames:
                candidate_holdings = indexed_frames.get("holdings", pd.DataFrame()).copy()
                candidate_rebalances = indexed_frames.get("rebalance_audit", pd.DataFrame()).copy()
                candidate_trades = indexed_frames.get("rebalance_trades", pd.DataFrame()).copy()
            contribution_series = {
                str(column).removeprefix("Contribution_"): self._finite_series(
                    joined[column]
                )
                for column in joined.columns
                if str(column).startswith("Contribution_")
            }
            weight_series = {
                str(column).removeprefix("Weight_"): self._finite_series(joined[column])
                for column in joined.columns
                if str(column).startswith("Weight_")
            }
            matrix_row = matrix_by_id.get(str(backtest_id), {})
            metrics_matrix = self._detail_metrics_matrix(raw_metrics, matrix_row)
            strategy_summary = self._detail_strategy_summary(strategy_config)
            configured_cost_rate = self._detail_number(
                strategy_summary.get("configured_cost_rate")
            )
            if configured_cost_rate is not None:
                if "Cost_rate" not in candidate_rebalances.columns:
                    candidate_rebalances["Cost_rate"] = configured_cost_rate
                else:
                    candidate_rebalances["Cost_rate"] = pd.to_numeric(
                        candidate_rebalances["Cost_rate"], errors="coerce"
                    ).fillna(configured_cost_rate)
            expected_symbols = [
                str(value)
                for value in self._dict_or_empty(strategy_config.get("universe")).get(
                    "symbols", []
                )
            ]
            close_frame = market_frames.get("close")
            loaded_symbols = (
                [str(value) for value in close_frame.columns]
                if close_frame is not None
                else []
            )
            ohlc_by_asset = self._detail_ohlc_by_asset(
                candidate_trades,
                market_frames,
            )
            payload = run_backtest_detail_bundle_via_cli(
                {
                    "run_id": run_id,
                    "backtest_id": str(backtest_id),
                    "label": str(backtest_id),
                    "asset": asset,
                    "result_type": "portfolio" if portfolio_mode else "single_asset",
                    "time": [str(value) for value in joined["Time"].tolist()],
                    "session_labels": [
                        str(value) for value in joined["Session_label"].tolist()
                    ],
                    "open": [float(value) for value in joined["Open"].tolist()],
                    "high": [float(value) for value in joined["High"].tolist()],
                    "low": [float(value) for value in joined["Low"].tolist()],
                    "close": [float(value) for value in joined["Close"].tolist()],
                    "equity": [
                        float(value) for value in joined["Equity_value"].tolist()
                    ],
                    "benchmark_equity": (
                        [float(value) for value in joined["BAH_Equity"].tolist()]
                        if "BAH_Equity" in joined.columns
                        else []
                    ),
                    "trade_action": (
                        [
                            int(value)
                            for value in self._finite_series(joined["Trade_action"])
                        ]
                        if "Trade_action" in joined.columns
                        else []
                    ),
                    "portfolio_returns": self._finite_series(
                        joined.get("Portfolio_return")
                    ),
                    "turnover": self._finite_series(joined.get("Turnover")),
                    "trade_cost": self._finite_series(joined.get("Trade_cost")),
                    "gross_exposure": self._finite_series(joined.get("Gross_exposure")),
                    "selected_count": finite_column(joined, "Selected_count") if "Selected_count" in joined else [],
                    "contribution_series": contribution_series,
                    "weight_series": weight_series,
                    **(session_asset_input(indexed_frames["equity_curve"]) if indexed_frames else {}),
                    "holding_rows": self._json_records(candidate_holdings),
                    "rebalance_rows": self._json_records(candidate_rebalances),
                    "allocation_change_rows": self._json_records(candidate_trades),
                    "strategy_summary": strategy_summary,
                    "parameter_summary": matrix_row.get("semantic_combo", {}),
                    "semantic_fields": matrix_row.get("semantic_fields", []),
                    "data_quality": {
                        "status": self._dict_or_empty(
                            matrix_row.get("result_validation")
                        ).get("status", "unknown"),
                        "result_validation": matrix_row.get("result_validation"),
                        "expected_symbols": expected_symbols,
                        "loaded_symbols": loaded_symbols,
                        "missing_symbols": sorted(
                            set(expected_symbols) - set(loaded_symbols)
                        ),
                    },
                    "risk_gate_rows": self._json_records(indexed_frames.get("risk_gate_events", pd.DataFrame())),
                    "risk_gate_summary": {
                        "enabled": not indexed_frames.get("risk_gate_events", pd.DataFrame()).empty,
                        "event_count": len(indexed_frames.get("risk_gate_events", [])),
                    },
                    "ohlc_by_asset": ohlc_by_asset,
                    "benchmark_label": str(
                        strategy_summary.get("benchmark_label") or "Benchmark"
                    ),
                    "metrics_matrix": metrics_matrix,
                    "source_hashes": source_hashes,
                    "artifact_source_refs": [
                        str(canonical_path),
                        str(backtest_path),
                        str(metrics_path),
                        str(metadata_path),
                        *[str(path) for path in indexed_sources],
                    ],
                    "generated_at": self._now_iso(),
                },
                timeout=60,
            )
            payload = complete_projection(
                payload, table_counts={name: len(frame) for name, frame in indexed_frames.items()},
                attribution_assets={str(key).removeprefix("Contribution_") for key in indexed_frames["equity_curve"] if str(key).startswith("Contribution_")} if indexed_frames else None,
            )
            safe_id = re.sub(r"[^A-Za-z0-9._-]+", "_", str(backtest_id)).strip("._-")
            if versioned:
                from uuid import uuid4
                safe_id += "_" + uuid4().hex
            detail_path = (
                self.registry.build_run_paths(run_id)["chart_payload_dir"]
                / f"backtest_detail_{safe_id or 'result'}.json"
            )
            shared_series = SharedChartSeriesStore(self.registry)
            shared_series.write_json(
                detail_path,
                shared_series.compact_backtest_detail(run_id, payload),
            )
            rows.append(
                {
                    "artifact_type": "backtest_detail_bundle_json",
                    "path": str(detail_path),
                    "required_by_pages": ["backtest_explorer"],
                    "status": "ready",
                    "generated_at": self._now_iso(),
                    "content_contract": "backtest-detail-index-v1",
                    "source_stage": "app_export",
                    "optional": False,
                    "notes": "Rust-projected detail with shared series stored by content hash.",
                    "candidate_id": str(backtest_id),
                }
            )
        return rows

    @staticmethod
    def _detail_alignment_keys(
        detail_group: pd.DataFrame, metric_group: pd.DataFrame
    ) -> tuple[pd.Series, pd.Series]:
        """Build a lossless detail/metrics join key.

        Legacy matrix exports may encode the same exchange session as a plain
        session date in the equity table and as the UTC session-close instant
        in metricstracker.  ``Session_label`` is the canonical one-to-one
        session identity, so it is safe only when both sides are complete,
        unique, and have exactly the same label set.  Otherwise fail closed;
        never truncate timestamps, fill rows, or borrow a different source.
        """
        if "Time" in detail_group.columns and "Time" in metric_group.columns:
            detail_times = detail_group["Time"].astype("string")
            metric_times = metric_group["Time"].astype("string")
            if (
                not detail_times.isna().any()
                and not metric_times.isna().any()
                and not detail_times.duplicated().any()
                and not metric_times.duplicated().any()
                and set(detail_times.tolist()) == set(metric_times.tolist())
            ):
                return "time:" + detail_times, "time:" + metric_times

        if (
            "Session_label" in detail_group.columns
            and "Session_label" in metric_group.columns
        ):
            detail_labels = detail_group["Session_label"].astype("string")
            metric_labels = metric_group["Session_label"].astype("string")
            if (
                not detail_labels.isna().any()
                and not metric_labels.isna().any()
                and not detail_labels.duplicated().any()
                and not metric_labels.duplicated().any()
                and set(detail_labels.tolist()) == set(metric_labels.tolist())
            ):
                return "session:" + detail_labels, "session:" + metric_labels
            raise ValueError("backtest detail session label alignment failed")
        raise ValueError("backtest detail time alignment is not lossless")

    @staticmethod
    def _read_optional_parquet(path: Optional[Path]) -> pd.DataFrame:
        return (
            pd.read_parquet(io_path(path))
            if path is not None and io_is_file(path)
            else pd.DataFrame()
        )

    @staticmethod
    def _candidate_rows(frame: pd.DataFrame, backtest_id: Any) -> pd.DataFrame:
        if frame.empty or "Backtest_id" not in frame.columns:
            return pd.DataFrame(columns=frame.columns)
        return frame[frame["Backtest_id"].astype(str) == str(backtest_id)].copy()

    @staticmethod
    def _finite_series(values: Any) -> List[float]:
        if values is None:
            return []
        series = pd.to_numeric(values, errors="coerce")
        if series.isna().any() or not np.isfinite(series.to_numpy()).all():
            raise ValueError(
                "detail contract numeric series contains non-finite values"
            )
        return [float(value) for value in series.tolist()]

    @staticmethod
    def _json_records(frame: pd.DataFrame) -> List[Dict[str, Any]]:
        if frame.empty:
            return []
        sanitized = frame.astype(object).where(pd.notna(frame), None)
        return json.loads(
            json.dumps(sanitized.to_dict("records"), ensure_ascii=False, default=str)
        )

    def _detail_market_frames(self, run_id: str) -> Dict[str, pd.DataFrame]:
        ref_path = (
            self.registry.resolve_run_paths(run_id)["snapshot_dir"]
            / "market_data_bundle_ref.json"
        )
        if not io_is_file(ref_path):
            return {}
        ref = self._read_json_artifact(ref_path)
        manifest_path = str(self._dict_or_empty(ref).get("manifest_path") or "")
        if not manifest_path:
            return {}
        request_path = self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "bound_engine_request.json"
        request = self._read_json_artifact(request_path) if io_is_file(request_path) else {}
        capability = (request.get("simulation") or {}).get("cash_quantity_capability") or {}
        requirements = request.get("data_requirements") or {}
        financial_window = (str(requirements["start_date"]), str(requirements["end_date"])) if capability.get("schema_version") == "cash_quantity_execution.v5" else None
        return MarketDataBundleV3.open(manifest_path).load_frames(financial_window=financial_window)

    def _detail_ohlc_by_asset(
        self,
        trades: pd.DataFrame,
        frames: Dict[str, pd.DataFrame],
    ) -> Dict[str, List[Dict[str, Any]]]:
        close = frames.get("close")
        if (
            trades.empty
            or close is None
            or close.empty
            or "Asset" not in trades.columns
        ):
            return {}
        output: Dict[str, List[Dict[str, Any]]] = {}
        for asset in trades["Asset"].dropna().astype(str).unique():
            if asset not in close.columns:
                continue
            rows: List[Dict[str, Any]] = []
            for timestamp in close.index:
                close_value = self._detail_number(close.at[timestamp, asset])
                if close_value is None:
                    continue
                row: Dict[str, Any] = {"time": str(timestamp)}
                for field in ("open", "high", "low", "close"):
                    frame = frames.get(field)
                    value = (
                        self._detail_number(frame.at[timestamp, asset])
                        if frame is not None
                        and timestamp in frame.index
                        and asset in frame.columns
                        else close_value
                    )
                    row[field] = close_value if value is None else value
                rows.append(row)
            if rows:
                output[str(asset)] = rows
        return output

    @staticmethod
    def _detail_number(value: Any) -> Optional[float]:
        try:
            number = float(value)
        except (TypeError, ValueError):
            return None
        return number if math.isfinite(number) else None

    @staticmethod
    def _detail_strategy_summary(config: Any) -> Dict[str, Any]:
        config = _RunOrchestrationMixin._dict_or_empty(config)
        platform = _RunOrchestrationMixin._dict_or_empty(config.get("platform"))
        data = _RunOrchestrationMixin._dict_or_empty(config.get("data"))
        universe = _RunOrchestrationMixin._dict_or_empty(config.get("universe"))
        benchmark = data.get("benchmark") or config.get("benchmark") or {}
        benchmark_label = (
            benchmark.get("label") or benchmark.get("symbol")
            if isinstance(benchmark, dict)
            else benchmark
        )
        fill_model = _RunOrchestrationMixin._dict_or_empty(config.get("fill_model"))
        cost = _RunOrchestrationMixin._dict_or_empty(fill_model.get("cost"))
        transaction_cost = _DetailProjectionMixin._detail_number(
            cost.get("transaction_cost")
        )
        slippage = _DetailProjectionMixin._detail_number(cost.get("slippage"))
        if transaction_cost is None or slippage is None:
            raise ValueError(
                "strategy summary requires explicit finite transaction_cost and slippage"
            )
        configured_cost_rate = transaction_cost + slippage
        return {
            "strategy_mode_id": platform.get("strategy_mode_id"),
            "strategy_profile_id": platform.get("strategy_profile_id"),
            "workflow_id": platform.get("workflow_id"),
            "asset_label": ", ".join(
                str(value) for value in universe.get("symbols", [])
            ),
            "benchmark_label": str(benchmark_label or "Benchmark"),
            "configured_cost_rate": configured_cost_rate,
            "cost_label": (
                f"transaction_cost={transaction_cost:g}, slippage={slippage:g}"
            ),
        }

    @staticmethod
    def _detail_metrics_matrix(
        raw_metrics: Dict[str, Any],
        matrix_row: Dict[str, Any],
    ) -> Dict[str, Any]:
        def canonical_metric(raw_key: str, matrix_key: str) -> Any:
            raw_value = raw_metrics.get(raw_key)
            return raw_value if raw_value is not None else matrix_row.get(matrix_key)

        raw_mapping = {
            "average_drawdown": "Average_drawdown",
            "annualized_std": "Annualized_std",
            "annualized_downside_risk": "Annualized_downside_risk",
            "sortino": "Sortino",
            "information_ratio": "Information_ratio",
            "alpha": "Alpha",
            "beta": "Beta",
            "exposure_time": "Exposure_time",
            "avg_trade_return": "Avg_trade_return",
            "max_consecutive_losses": "Max_consecutive_losses",
            "bah_calmar": "BAH_Calmar",
            "bah_total_return": "BAH_Total_return",
            "bah_cagr": "BAH_Annualized_return (CAGR)",
            "bah_sharpe": "BAH_Sharpe",
            "bah_max_drawdown": "BAH_Max_drawdown",
        }
        metrics = {
            key: (
                raw_metrics.get(source_key)
                if raw_metrics.get(source_key) is not None
                else matrix_row.get(key)
            )
            for key, source_key in raw_mapping.items()
        }
        metrics.update(
            {
                "total_return": canonical_metric("Total_return", "total_return"),
                "cagr": canonical_metric("Annualized_return (CAGR)", "cagr"),
                "sharpe": canonical_metric("Sharpe", "sharpe"),
                "max_drawdown": canonical_metric("Max_drawdown", "max_drawdown"),
                "trade_count": canonical_metric("Trade_count", "trade_count"),
                "rebalance_count": matrix_row.get("rebalance_count"),
                "avg_turnover": matrix_row.get("avg_turnover"),
                "avg_gross_exposure": matrix_row.get("avg_gross_exposure"),
            }
        )
        # Older portfolio exports legitimately stored ``None`` for metrics
        # that cannot be calculated (for example Calmar when drawdown is zero),
        # but they did not carry the keys at all.  Keep the values unavailable
        # instead of inventing them; the Rust detail projector and API reader
        # can now expose the complete, stable metric shape with explicit nulls.
        legacy_metric_sources = {
            "average_loss": ("Average_loss", "average_loss"),
            "average_win": ("Average_win", "average_win"),
            "avg_holdings": ("Average_holdings", "avg_holdings"),
            "calmar": ("Calmar", "calmar"),
            "gross_loss": ("Gross_loss", "gross_loss"),
            "gross_profit": ("Gross_profit", "gross_profit"),
            "kurtosis": ("Kurtosis", "kurtosis"),
            "max_consecutive_wins": (
                "Max_consecutive_wins",
                "max_consecutive_wins",
            ),
            "recovery_factor": ("Recovery_factor", "recovery_factor"),
            "skewness": ("Skewness", "skewness"),
            "win_rate": ("Win_rate", "win_rate"),
        }
        for metric_key, (raw_key, matrix_key) in legacy_metric_sources.items():
            value = raw_metrics.get(raw_key)
            if value is None:
                value = matrix_row.get(matrix_key)
            metrics.setdefault(metric_key, value)
        return metrics

    @serialized_projection("projection")
    def materialize_backtest_detail(self, run_id: str, backtest_id: str) -> Path:
        from app.api.backtest_detail_contract import BacktestDetailContractService
        contract = BacktestDetailContractService(self.registry)
        try:
            contract.load_initial(run_id, backtest_id)
            _, current_path = self.registry.result_packages.require_candidate_artifact(
                run_id, backtest_id, ("backtest_detail_bundle_json", "backtest_detail_index")
            )
            return current_path
        except (FileNotFoundError, ValueError):
            pass
        return self._materialize_backtest_detail_locked(run_id, backtest_id)

    def _materialize_backtest_detail_locked(self, run_id: str, backtest_id: str) -> Path:
        try:
            manifest = self.registry.load_artifact_manifest(run_id)
        except ResultPackageError as exc:
            if exc.is_preverification_absence:
                raise FileNotFoundError(
                    f"Committed result package is unavailable for run {run_id}"
                ) from exc
            raise
        artifacts = []
        source_types = {
            "backtester_parquet", "portfolio_equity_curve_parquet",
            "portfolio_execution_equity_curve_parquet", "metricstracker_parquet",
            "metricstracker_metadata", "portfolio_matrix_summary_json",
            "portfolio_holdings_parquet", "portfolio_rebalance_audit_parquet",
            "portfolio_rebalance_trades_parquet",
        }
        for item in manifest.get("artifacts", []):
            if not isinstance(item, dict) or str(item.get("status") or "") != "ready":
                continue
            if item.get("artifact_type") not in source_types and item.get("schema_version") != "canonical_result_bundle.v1":
                continue
            try:
                artifacts.append(self.registry.verified_artifact_path(run_id, item))
            except ResultPackageError as exc:
                if exc.is_preverification_absence:
                    raise FileNotFoundError(
                        f"Committed result package is unavailable for run {run_id}"
                    ) from exc
                raise
            except ValueError:
                continue
        generated = self._write_backtest_detail_payloads(
            run_id,
            artifacts,
            target_backtest_id=backtest_id,
            verify_source=lambda path: self.registry.result_packages.verify_artifact_path(run_id, path),
            versioned=True,
        )
        if not generated:
            raise FileNotFoundError(
                f"Full detail artifacts are unavailable for backtest {backtest_id}"
            )
        detail_path = Path(str(generated[0]["path"]))
        index = self._read_json_artifact(detail_path)
        store = self.registry.result_packages
        shared = SharedChartSeriesStore(self.registry)
        existing_details = [
            item for item in manifest.get("artifacts", [])
            if item.get("candidate_id") == backtest_id
            and item.get("artifact_type") in {"backtest_detail_bundle_json", "backtest_detail_index"}
        ]
        if len(existing_details) > 1:
            raise ValueError("candidate detail artifact is not uniquely published")
        detail_type = (
            existing_details[0]["artifact_type"]
            if existing_details else "backtest_detail_bundle_json"
        )
        specs = [{
            "path": detail_path, "artifact_type": detail_type,
            "candidate_id": backtest_id, "schema_version": index["schema_version"], "row_count": 1,
        }]
        seen: set[Path] = set()
        retained_paths = {
            Path(item["path"]).resolve() for item in manifest.get("artifacts", [])
        }

        def collect_refs(value: Any) -> None:
            if isinstance(value, dict):
                if value.get("schema_version") == "chart_shared_series_ref.v1":
                    path = shared._path(run_id, value["series_id"]).resolve()
                    if path in seen:
                        return
                    seen.add(path)
                    if path not in retained_paths:
                        specs.append({
                            "path": path, "artifact_type": "chart_shared_series_json",
                            "schema_version": "chart_shared_series.v1", "row_count": 1,
                        })
                else:
                    for child in value.values():
                        collect_refs(child)
            elif isinstance(value, list):
                for child in value:
                    collect_refs(child)

        collect_refs(index)
        store.append_artifacts(
            run_id=run_id, artifacts=specs,
            replace_candidate_artifacts=[(backtest_id, detail_type)],
        )
        return detail_path
