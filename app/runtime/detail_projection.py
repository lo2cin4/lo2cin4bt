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

from .run_orchestration import _RunOrchestrationMixin


# Mixin attributes are supplied by AppRuntimeService composition.
# mypy: disable-error-code="attr-defined"


class _DetailProjectionMixin:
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
            if candidate_path.suffix.lower() != ".json" or not candidate_path.exists():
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

        metrics_projection = pd.read_parquet(metrics_path)
        if metrics_projection.empty:
            return rows
        required_columns = ["Time", "Equity_value"]
        if any(column not in metrics_projection.columns for column in required_columns):
            raise ValueError("metricstracker output is missing Time or Equity_value")
        projection = metrics_projection.copy()
        execution_path: Optional[Path] = None
        registry_entry = self.registry.load_registry_entry(run_id)
        execution_bar_spec = self._dict_or_empty(
            registry_entry.get("execution_bar_spec")
        )
        if execution_bar_spec.get("unit") in {"minute", "hour"}:
            execution_path = self._select_primary_artifact(
                artifacts,
                "portfolio_execution_equity_curve_parquet",
            )
            if execution_path is None:
                raise ValueError(
                    "intraday plot requires portfolio_execution_equity_curve_parquet"
                )
            projection = pd.read_parquet(execution_path)
            required_execution = {
                "Backtest_id",
                "Time",
                "Equity_value",
                "Session_label",
            }
            if projection.empty or not required_execution.issubset(projection.columns):
                raise ValueError(
                    "intraday execution equity artifact is empty or incomplete"
                )
        projection["Equity_value"] = pd.to_numeric(
            projection["Equity_value"], errors="coerce"
        )
        projection = projection.dropna(subset=["Time", "Equity_value"])
        if projection.empty:
            raise ValueError("metricstracker output has no finite strategy equity rows")
        from runtime_transport.rust_core_bridge import run_plot_bundle_via_cli

        plot_series: List[Dict[str, Any]] = []
        if "Backtest_id" in projection.columns:
            grouped_projection = list(projection.groupby("Backtest_id", sort=False))
            for backtest_id, group in grouped_projection:
                plot_series.append(
                    {
                        "series_id": str(backtest_id),
                        "label": str(backtest_id),
                        "x": [str(value) for value in group["Time"].tolist()],
                        "y": [float(value) for value in group["Equity_value"].tolist()],
                    }
                )
        else:
            plot_series.append(
                {
                    "series_id": "strategy",
                    "label": "Strategy",
                    "x": [str(value) for value in projection["Time"].tolist()],
                    "y": [
                        float(value) for value in projection["Equity_value"].tolist()
                    ],
                }
            )
        benchmark_group = metrics_projection
        if "Backtest_id" in metrics_projection.columns:
            benchmark_group = next(
                iter(metrics_projection.groupby("Backtest_id", sort=False))
            )[1]
        if "BAH_Equity" in benchmark_group.columns:
            benchmark_group = benchmark_group.dropna(subset=["Time", "BAH_Equity"])
        if "BAH_Equity" in benchmark_group.columns and not benchmark_group.empty:
            plot_series.append(
                {
                    "series_id": "benchmark",
                    "label": "Buy and Hold",
                    "x": [str(value) for value in benchmark_group["Time"].tolist()],
                    "y": [
                        float(value) for value in benchmark_group["BAH_Equity"].tolist()
                    ],
                }
            )

        payload = run_plot_bundle_via_cli(
            {
                "run_id": run_id,
                "chart_type": "asset_curve_compare",
                "title": "Asset Curve Overview",
                "series": plot_series,
                "x_axis": "time",
                "y_axis": "equity",
                "source_hashes": list(canonical_bundle.get("result_hashes") or []),
                "artifact_source_refs": [
                    str(canonical_path),
                    str(metrics_path),
                    *([str(execution_path)] if execution_path is not None else []),
                ],
                "generated_at": self._now_iso(),
            },
            timeout=60,
        )

        chart_path = (
            self.registry.build_run_paths(run_id)["chart_payload_dir"]
            / "asset_curve_compare.json"
        )
        shared_series = SharedChartSeriesStore(self.registry)
        shared_series.write_json(
            chart_path,
            shared_series.compact_plot_bundle(run_id, payload),
        )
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

        metric_col = next(
            (
                col
                for col in ["oos_calmar", "oos_sharpe", "oos_total_return"]
                if col in df.columns
            ),
            None,
        )
        if metric_col is None:
            return rows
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

    def _write_backtest_detail_payloads(
        self,
        run_id: str,
        artifacts: List[Path],
        *,
        target_backtest_id: Optional[str] = None,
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
            if candidate_path.suffix.lower() != ".json" or not candidate_path.exists():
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

        backtest = pd.read_parquet(backtest_path)
        metrics = pd.read_parquet(metrics_path)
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
            self._read_json_artifact(strategy_path) if strategy_path.is_file() else {}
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
            if detail_group.empty:
                continue
            if portfolio_mode:
                nav = pd.to_numeric(detail_group["Equity_value"], errors="coerce")
                for column in ("Open", "High", "Low", "Close"):
                    detail_group[column] = nav
                detail_group["Trading_instrument"] = "PORTFOLIO_NAV"
            metric_group = metric_group.copy()
            detail_group["__time_key"] = detail_group["Time"].astype(str)
            metric_group["__time_key"] = metric_group["Time"].astype(str)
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
                    in {"Portfolio_return", "Turnover", "Trade_cost", "Gross_exposure"}
                    or str(column).startswith(("Contribution_", "Weight_"))
                )
            raw_columns = [
                column for column in raw_columns if column in detail_group.columns
            ]
            metric_columns = ["__time_key", "Session_label", "Equity_value"]
            if "BAH_Equity" in metric_group.columns:
                metric_columns.append("BAH_Equity")
            joined = detail_group[raw_columns].merge(
                metric_group[metric_columns], on="__time_key", how="inner"
            )
            if joined.empty:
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
            joined = joined.dropna(subset=numeric_required)
            if joined.empty:
                raise ValueError(
                    f"backtest detail has no finite rows for {backtest_id}"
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
                    "contribution_series": contribution_series,
                    "weight_series": weight_series,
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
                    "risk_gate_rows": [],
                    "risk_gate_summary": {"enabled": False, "event_count": 0},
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
                    ],
                    "generated_at": self._now_iso(),
                },
                timeout=60,
            )
            safe_id = re.sub(r"[^A-Za-z0-9._-]+", "_", str(backtest_id)).strip("._-")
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
                }
            )
        return rows

    @staticmethod
    def _read_optional_parquet(path: Optional[Path]) -> pd.DataFrame:
        return (
            pd.read_parquet(path)
            if path is not None and path.is_file()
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
        if not ref_path.is_file():
            return {}
        ref = self._read_json_artifact(ref_path)
        manifest_path = str(self._dict_or_empty(ref).get("manifest_path") or "")
        return (
            MarketDataBundleV3.open(manifest_path).load_frames()
            if manifest_path
            else {}
        )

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
            key: raw_metrics.get(source_key) for key, source_key in raw_mapping.items()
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
        return metrics

    def materialize_backtest_detail(self, run_id: str, backtest_id: str) -> Path:
        manifest = self.registry.load_artifact_manifest(run_id)
        artifacts = [
            Path(str(item.get("path") or ""))
            for item in manifest.get("artifacts", [])
            if isinstance(item, dict)
            and str(item.get("status") or "") == "ready"
            and Path(str(item.get("path") or "")).is_file()
        ]
        generated = self._write_backtest_detail_payloads(
            run_id,
            artifacts,
            target_backtest_id=backtest_id,
        )
        if not generated:
            raise FileNotFoundError(
                f"Full detail artifacts are unavailable for backtest {backtest_id}"
            )
        return Path(str(generated[0]["path"]))
