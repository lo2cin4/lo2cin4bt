"""Strict metrics overview projection from versioned JSON contracts only."""

from __future__ import annotations

import json
import math
import copy
import hashlib
from pathlib import Path
from typing import Any, Dict, Optional

import pandas as pd

from app.runtime.registry import AppRegistry
from app.runtime.result_package import ResultPackageError
from app.runtime.artifact_coordination import serialized_projection
from .shared_chart_series import SharedChartSeriesStore
from .static_result_projections import build_benchmark_projection
from .time_context import strategy_time_summary
from .strategy_execution_summary import position_decision_labels, perpetual_execution_labels
from backtester.EngineRequest_backtester import validate_canonical_candidate_id
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.ops.support_checker import timeline_action_is_pre_session_known
from runtime_contracts.windows_path_io import io_path, is_file as io_is_file, read_text as io_read_text


METRICS_OVERVIEW_SCHEMA_VERSION = "1.32"
METRIC_KEYS = {
    "total_return": "Total_return",
    "cagr": "Annualized_return (CAGR)",
    "sharpe": "Sharpe",
    "sortino": "Sortino",
    "calmar": "Calmar",
    "max_drawdown": "Max_drawdown",
    "intraday_max_drawdown": "Intraday_max_drawdown",
    "average_drawdown": "Average_drawdown",
    "recovery_factor": "Recovery_factor",
    "std": "Std",
    "annualized_std": "Annualized_std",
    "downside_risk": "Downside_risk",
    "annualized_downside_risk": "Annualized_downside_risk",
    "information_ratio": "Information_ratio",
    "alpha": "Alpha",
    "beta": "Beta",
    "trade_count": "Trade_count",
    "win_rate": "Win_rate",
    "profit_factor": "Profit_factor",
    "avg_trade_return": "Avg_trade_return",
    "max_consecutive_losses": "Max_consecutive_losses",
    "exposure_time": "Exposure_time",
    "max_holding_period_ratio": "Max_holding_period_ratio",
    "bah_total_return": "BAH_Total_return",
    "excess_return": "Excess_return",
    "bah_cagr": "BAH_Annualized_return (CAGR)",
    "bah_sharpe": "BAH_Sharpe",
    "bah_calmar": "BAH_Calmar",
    "bah_max_drawdown": "BAH_Max_drawdown",
}
CATEGORIES = {
    "top_3_sharpe": ("Top 3 Sharpe", "sharpe"),
    "top_3_return": ("Top 3 Return", "total_return"),
    "top_3_cagr": ("Top 3 CAGR", "cagr"),
    "top_3_calmar": ("Top 3 Calmar", "calmar"),
    "top_3_sortino": ("Top 3 Sortino", "sortino"),
    "top_3_recovery_factor": ("Top 3 Recovery Factor", "recovery_factor"),
    "top_3_information_ratio": ("Top 3 Information Ratio", "information_ratio"),
    "top_3_profit_factor": ("Top 3 Profit Factor", "profit_factor"),
    "top_3_lowest_mdd": ("Top 3 Lowest MDD", "max_drawdown"),
    "top_3_excess_return": ("Top 3 Excess Return", "excess_return"),
}


_serialize_metrics_projection = serialized_projection("metrics")

class MetricsContractPayloadService:
    def __init__(self, registry: AppRegistry):
        self.registry = registry
        self.shared_series = SharedChartSeriesStore(registry)

    @_serialize_metrics_projection
    @serialized_projection("projection")
    def ensure(
        self, run_id: str, *, force: bool = False, publish: bool = False
    ) -> Path:
        output_path = (
            self.registry.resolve_run_paths(run_id)["chart_payload_dir"]
            / "metrics_overview_payload.json"
        )
        if output_path.exists() and not force:
            if self._cached_summary(run_id, output_path) is not None:
                return output_path

        plot_path = (
            self.registry.resolve_run_paths(run_id)["chart_payload_dir"]
            / "asset_curve_compare.json"
        )
        if not plot_path.is_file():
            raise FileNotFoundError(
                f"metrics overview PlotBundle index not found for run {run_id}"
            )
        plot_index = self._read_json(plot_path, {})
        if plot_index.get("schema_version") == "plot_bundle_index.v1":
            self.shared_series._validate_index(run_id, plot_index,
                schema_version="plot_bundle_index.v1", contract_id="lo2cin4bt.plot_bundle_index.v1")
            # Reject missing canonical provenance before normalizing CONFIG or
            # scanning curves. Successful paths still run every later check.
            self._validated_canonical_source(plot_index["payload"])
        strategy_config_path = (
            self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "strategy_run.json"
        )
        strategy_config = self._read_json(strategy_config_path, {})
        if (
            isinstance(strategy_config, dict)
            and strategy_config.get("schema_version") == "strategy_run"
            and isinstance(strategy_config.get("platform"), dict)
        ):
            strategy_config = normalize_strategy_run_config(strategy_config)
        indexed_projection = None
        if plot_index.get("schema_version") == "plot_bundle_index.v1":
            indexed_projection = self._indexed_plot_projection(
                run_id, plot_index, strategy_config
            )
            plot_bundle = indexed_projection["plot_bundle"]
        else:
            plot_bundle = self.shared_series.materialize_plot_bundle(run_id, plot_index)
        self._validate_plot_bundle(plot_bundle)
        canonical_path = self._validated_canonical_source(plot_bundle)
        metadata_path = self._artifact_path(run_id, "metricstracker_metadata")
        if metadata_path is None:
            raise FileNotFoundError(
                "metrics contract requires metricstracker artifact metadata"
            )
        metadata_rows = self._read_json(metadata_path, [])
        canonical = self._read_json(canonical_path, {})
        if canonical.get("artifact_type") == "cash_spot_bundle":
            metadata_rows = []
            seen_paths = set()
            manifest = self.registry.load_artifact_manifest(run_id)
            for item in manifest.get("artifacts", []):
                if item.get("artifact_type") != "metricstracker_metadata":
                    continue
                path = self.registry.verified_artifact_path(run_id, item)
                if str(path) in seen_paths:
                    continue
                seen_paths.add(str(path))
                values = self._read_json(path, [])
                if not isinstance(values, list):
                    raise ValueError("cash metrics metadata must be a row list")
                metadata_rows.extend(values)
            expected = {item["strategy_id"] for item in canonical.get("candidates", [])}
            observed = [item.get("Backtest_id") for item in metadata_rows]
            if len(observed) != len(expected) or set(observed) != expected:
                raise ValueError("cash metrics metadata candidate exact-set differs")
        if not isinstance(metadata_rows, list) or not metadata_rows:
            raise FileNotFoundError(
                "metrics contract metadata JSON is missing or empty"
            )
        perpetual_basis = self._perpetual_annualization(
            run_id, metadata_rows, self._read_json(canonical_path, {}), plot_bundle)
        annualization = perpetual_basis or self._annualization_contract(metadata_rows)

        matrix_path = self._artifact_path(run_id, "portfolio_matrix_summary_json")
        matrix_summary = (
            self._read_json(matrix_path, {}) if matrix_path is not None else {}
        )
        matrix_rows = (
            matrix_summary.get("rows", [])
            if isinstance(matrix_summary, dict)
            and matrix_summary.get("schema_version") == "portfolio_matrix_summary.v1"
            and isinstance(matrix_summary.get("rows"), list)
            else []
        )
        matrix_by_id = {
            str(item.get("backtest_id") or ""): item
            for item in matrix_rows
            if isinstance(item, dict)
        }
        rows = [
            self._metric_row(item) for item in metadata_rows if isinstance(item, dict)
        ]
        for row in rows:
            if perpetual_basis is not None:
                row['annualization'] = copy.deepcopy(annualization)
            matrix_row = matrix_by_id.get(str(row.get("backtest_id") or ""))
            if not isinstance(matrix_row, dict):
                continue
            row["label"] = str(matrix_row.get("label") or row["label"])
            row["label_source"] = "canonical_matrix_summary"
            matrix_strategy_id = validate_canonical_candidate_id(
                matrix_row.get("strategy_id")
            )
            if matrix_strategy_id != row["backtest_id"]:
                raise ValueError(
                    "Parameter Matrix strategy_id does not match Rust metrics Backtest_id"
                )
            row["strategy_id"] = matrix_strategy_id
            for key in (
                "semantic_combo",
                "semantic_fields",
                "result_materialization",
                "rebalance_count",
                "trade_count",
                "avg_turnover",
                "avg_gross_exposure",
                "result_validation",
                "candidate_detail_artifact",
                "candidate_detail_locator",
            ):
                if key in matrix_row:
                    row[key] = matrix_row[key]
            # metricstracker is the canonical metrics authority. The matrix
            # summary is generated earlier and may contain null placeholders,
            # so it can only fill values that metricstracker did not produce.
            for key in (
                "total_return",
                "cagr",
                "sharpe",
                "max_drawdown",
                "intraday_max_drawdown",
            ):
                if row.get(key) is None and matrix_row.get(key) is not None:
                    row[key] = matrix_row[key]
        series = []
        benchmark_projection = (
            indexed_projection["benchmark_projection"] if indexed_projection else
            build_benchmark_projection(strategy_config, plot_bundle["series"])
        )
        benchmark_series = benchmark_projection["benchmark_series"]
        for item in ([] if indexed_projection else plot_bundle["series"]):
            projected = {
                "backtest_id": str(item["series_id"]),
                "label": str(item["label"]),
                "x": list(item["x"]),
                "y": list(item["y"]),
            }
            if projected["backtest_id"] == "benchmark":
                continue
            else:
                series.append(projected)
        if indexed_projection:
            series = indexed_projection["series"]
        series_by_id = {
            str(item.get("backtest_id") or ""): item
            for item in series
            if isinstance(item, dict)
        }
        for row in rows:
            source_series = series_by_id.get(str(row.get("backtest_id") or ""), {})
            x_values = (
                source_series.get("x", []) if isinstance(source_series, dict) else []
            )
            if indexed_projection and row["backtest_id"] in indexed_projection["date_ranges"]:
                row["date_range_start"], row["date_range_end"] = indexed_projection["date_ranges"][row["backtest_id"]]
            elif isinstance(x_values, list) and x_values:
                row["date_range_start"] = str(x_values[0])
                row["date_range_end"] = str(x_values[-1])
        categories = {
            category_id: [
                str(row["backtest_id"])
                for row in sorted(
                    [row for row in rows if self._finite(row.get(metric_key)) is not None],
                    key=lambda row: self._sort_value(row.get(metric_key)),
                    reverse=True,
                )[:3]
            ]
            for category_id, (_label, metric_key) in CATEGORIES.items()
        }
        registry_entry = self.registry.load_registry_entry(run_id)
        cash_rows = self._read_json(self.registry.resolve_run_paths(run_id)['snapshot_dir'] / 'backtest_result_index.json', {}).get('backtests', [])
        cash_account = bool(cash_rows) and all(row.get('result_type') == 'cash_ledger_only' for row in cash_rows)
        result_type = 'cash_spot' if cash_account else ('usdt_perpetual' if perpetual_basis is not None else ("portfolio" if matrix_rows else "single_asset"))
        strategy_summary = self._strategy_summary(run_id, registry_entry)
        strategy_summary["annualization"] = copy.deepcopy(annualization)
        portfolio_runs = (
            self._portfolio_runs(run_id, rows, strategy_summary)
            if result_type == "portfolio"
            else []
        )
        payload = {
            "schema_version": METRICS_OVERVIEW_SCHEMA_VERSION,
            "contract_id": "lo2cin4bt-app-metrics-overview-payload-v1",
            "projection_source": "validated_json_contracts",
            "run_id": run_id,
            "result_type": result_type,
            "artifact_type": (
                'perpetual_backtest_bundle' if result_type == 'usdt_perpetual' else "multi_asset_portfolio_matrix_bundle"
                if result_type == "portfolio"
                else "single_asset_backtest"
            ),
            "strategy_summary": strategy_summary,
            "time_context": copy.deepcopy(strategy_summary.get("time_context")),
            "annualization": annualization,
            "default_category": "top_3_sharpe",
            "available_categories": [
                {"id": category_id, "label": label}
                for category_id, (label, _metric_key) in CATEGORIES.items()
            ],
            "rows": rows,
            "series": series,
            "benchmark_series": benchmark_series,
            "benchmark_status": benchmark_projection["benchmark_status"],
            "categories": categories,
            "generated_at": plot_bundle["generated_at"],
            "source_hashes": list(plot_bundle["source_hashes"]),
            "artifact_source_refs": [
                str(plot_path),
                str(metadata_path),
                str(canonical_path),
            ],
        }
        if matrix_path is not None:
            payload["artifact_source_refs"].append(str(matrix_path))
        if result_type == "portfolio":
            payload["portfolio"] = {
                "summary": rows[0] if rows else {},
                "runs": portfolio_runs,
                "matrix_summary": {
                    "row_count": matrix_summary.get("row_count"),
                    "variant_count": matrix_summary.get("variant_count"),
                    "retained_result_count": matrix_summary.get(
                        "retained_result_count"
                    ),
                    "compact_result_count": matrix_summary.get("compact_result_count"),
                    "coverage": matrix_summary.get("coverage"),
                },
            }
        if indexed_projection:
            compact_payload = dict(payload)
            compact_payload.pop("series")
            compact_payload.pop("benchmark_series")
            overview_index = {
                "schema_version": "metrics_overview_index.v1",
                "contract_id": "lo2cin4bt.metrics_overview_index.v1",
                "run_id": str(run_id), "payload": compact_payload,
                "series": series, "benchmark_series": benchmark_series,
            }
        else:
            overview_index = self.shared_series.compact_metrics_overview(run_id, payload)
        self.shared_series.write_json(output_path, overview_index)
        if publish and canonical.get("artifact_type") in {
            "multi_asset_portfolio_matrix_bundle", "perpetual_backtest_bundle", "cash_spot_bundle",
        }:
            # Only newly built indexes can enter the package here. A previously
            # saved projection still has to pass the worker's normal read path.
            try:
                self.registry.result_packages.verify_artifact_path(run_id, canonical_path)
                self.registry.append_result_package_artifacts(
                    run_id=run_id,
                    artifacts=[{
                        "path": output_path,
                        "artifact_type": "metrics_overview_payload_json",
                        "schema_version": "metrics_overview_index.v1",
                        "row_count": 1,
                    }],
                    replace_artifact_types={"metrics_overview_payload_json"},
                )
            except ResultPackageError:
                # A package that cannot admit the index keeps serving it through
                # the worker's existing projection contract.
                pass
        return output_path

    def _indexed_plot_projection(self, run_id, index, strategy_config):
        """Reuse verified full curve refs without retaining every curve in Python."""
        plot = dict(index.get("payload", {}))
        plot["series"] = []
        series, dates = [], {}
        benchmark = build_benchmark_projection(strategy_config, [])
        benchmark_seen = False
        for ref_item, item in self.shared_series.iter_verified_plot_series(run_id, index):
            plot["series"].append({
                key: value for key, value in item.items() if key not in {"x", "y"}
            })
            if str(item.get("series_id")) == "benchmark":
                if not benchmark_seen:
                    benchmark = build_benchmark_projection(strategy_config, [item])
                    value = benchmark["benchmark_series"]
                    if value is not None:
                        benchmark["benchmark_series"] = {
                            key: field for key, field in value.items() if key not in {"x", "y"}
                        }
                        benchmark["benchmark_series"]["data_ref"] = dict(ref_item["data_ref"])
                    del value
                    benchmark_seen = True
            else:
                candidate = str(item["series_id"])
                series.append({"backtest_id": candidate, "label": str(item["label"]),
                               "data_ref": dict(ref_item["data_ref"])})
                if item["x"]:
                    dates[candidate] = (str(item["x"][0]), str(item["x"][-1]))
            del item
        return {"plot_bundle": plot, "series": series, "date_ranges": dates,
                "benchmark_projection": benchmark}

    @_serialize_metrics_projection
    def load(self, run_id: str, *, force: bool = False) -> Dict[str, Any]:
        output_path = (
            self.registry.resolve_run_paths(run_id)["chart_payload_dir"]
            / "metrics_overview_payload.json"
        )
        if output_path.exists() and not force:
            cached = self._cached_summary(run_id, output_path)
            if cached is not None:
                return cached
        path = self.ensure(run_id, force=force)
        return self.shared_series.materialize_metrics_overview_summary(
            run_id,
            self._read_json(path, {}),
        )

    def _cached_summary(
        self, run_id: str, path: Path
    ) -> Dict[str, Any] | None:
        index = self._read_json(path, {})
        if not (
            isinstance(index, dict)
            and index.get("schema_version") == "metrics_overview_index.v1"
            and index.get("contract_id") == "lo2cin4bt.metrics_overview_index.v1"
            and index.get("run_id") == run_id
        ):
            return None
        summary = self.shared_series.materialize_metrics_overview_summary(
            run_id, index
        )
        if not (
            summary.get("schema_version") == METRICS_OVERVIEW_SCHEMA_VERSION
            and isinstance(summary.get("annualization"), dict)
            and isinstance(summary.get("strategy_summary"), dict)
            and isinstance(summary["strategy_summary"].get("time_context"), dict)
        ):
            return None
        return summary

    @_serialize_metrics_projection
    def load_series(
        self,
        run_id: str,
        *,
        candidate_ids: list[str] | None = None,
        include_benchmark: bool = True,
        point_limit: int = 2000,
    ) -> Dict[str, Any]:
        path = self.ensure(run_id)
        index = self._read_json(path, {})
        return self.shared_series.materialize_metrics_series(
            run_id,
            index,
            candidate_ids=candidate_ids,
            include_benchmark=include_benchmark,
            point_limit=point_limit,
        )

    def _portfolio_runs(
        self,
        run_id: str,
        rows: list[Dict[str, Any]],
        strategy_summary: Dict[str, Any],
    ) -> list[Dict[str, Any]]:
        trade_path = self._artifact_path(run_id, "portfolio_rebalance_trades_parquet")
        trades_by_id: Dict[str, list[Dict[str, Any]]] = {}
        if trade_path is not None:
            frame = pd.read_parquet(io_path(trade_path))
            if "Backtest_id" in frame.columns:
                for backtest_id, group in frame.groupby("Backtest_id", sort=False):
                    trades_by_id[str(backtest_id)] = self._records(group)
        loaded_symbols = self._lineage_loaded_symbols(run_id)
        benchmark_label = str(strategy_summary.get("benchmark_label") or "Benchmark")
        runs: list[Dict[str, Any]] = []
        for row in rows:
            backtest_id = str(row.get("backtest_id") or "")
            allocation_rows = trades_by_id.get(backtest_id, [])
            validation = row.get("result_validation")
            runs.append(
                {
                    "summary": row,
                    "allocation_change_rows": allocation_rows,
                    "turnover_summary": {
                        "active_rebalance_events": row.get("rebalance_count"),
                        "trade_events": len(allocation_rows),
                        "avg_trade_turnover": row.get("avg_turnover"),
                    },
                    "data_quality": {
                        "status": (
                            validation.get("status")
                            if isinstance(validation, dict)
                            else "unknown"
                        ),
                        "result_validation": validation,
                        "loaded_symbols": loaded_symbols,
                    },
                    "benchmark_label": benchmark_label,
                }
            )
        return runs

    def _lineage_loaded_symbols(self, run_id: str) -> list[str]:
        """Return observed runtime symbols only from an intact consumed snapshot."""

        paths = self.registry.resolve_run_paths(run_id)
        snapshot_dir = paths["snapshot_dir"].resolve()
        manifest = self._read_json(snapshot_dir / "data_lineage_manifest.json", {})
        if not (
            isinstance(manifest, dict)
            and manifest.get("schema_version") == "1.0"
            and manifest.get("contract_id") == "lo2cin4bt-app-data-lineage-manifest-v1"
            and manifest.get("run_id") == run_id
        ):
            return []

        consumed = manifest.get("consumed_data_snapshot")
        universe = manifest.get("universe_provenance")
        if not (
            isinstance(consumed, dict)
            and consumed.get("schema_version") == "consumed_data_snapshot.v1"
            and consumed.get("status") == "captured"
            and isinstance(consumed.get("row_count"), int)
            and consumed["row_count"] > 0
            and isinstance(consumed.get("column_list"), list)
            and all(isinstance(column, str) and column for column in consumed["column_list"])
            and isinstance(universe, dict)
            and universe.get("schema_version") == "universe_provenance.v1"
            and isinstance(universe.get("runtime_symbols"), list)
            and all(isinstance(symbol, str) and symbol for symbol in universe["runtime_symbols"])
        ):
            return []

        expected_snapshot = (snapshot_dir / "consumed_market_data.parquet").resolve()
        declared_path = consumed.get("path")
        if not isinstance(declared_path, str) or not declared_path:
            return []
        declared_snapshot = Path(declared_path)
        if not declared_snapshot.is_absolute():
            declared_snapshot = (self.registry.repo_root / declared_snapshot).resolve()
        else:
            declared_snapshot = declared_snapshot.resolve()
        if declared_snapshot != expected_snapshot or not expected_snapshot.is_file():
            return []

        declared_hash = consumed.get("content_hash")
        if not (
            isinstance(declared_hash, str)
            and declared_hash.startswith("sha256:")
            and len(declared_hash) == 71
            and all(character in "0123456789abcdef" for character in declared_hash[7:])
        ):
            return []
        digest = hashlib.sha256()
        with expected_snapshot.open("rb") as source:
            for chunk in iter(lambda: source.read(1024 * 1024), b""):
                digest.update(chunk)
        if "sha256:" + digest.hexdigest() != declared_hash:
            return []

        observed_columns = set(consumed["column_list"])
        return list(dict.fromkeys(
            symbol
            for symbol in universe["runtime_symbols"]
            if symbol in observed_columns
        ))

    def _strategy_summary(
        self, run_id: str, registry_entry: Dict[str, Any]
    ) -> Dict[str, Any]:
        strategy_path = (
            self.registry.resolve_run_paths(run_id)["snapshot_dir"]
            / "strategy_run.json"
        )
        config = self._read_json(strategy_path, {})
        if (
            isinstance(config, dict)
            and config.get("schema_version") == "strategy_run"
            and isinstance(config.get("platform"), dict)
        ):
            config = normalize_strategy_run_config(config)
        platform = config.get("platform", {}) if isinstance(config, dict) else {}
        data = config.get("data", {}) if isinstance(config, dict) else {}
        universe = config.get("universe", {}) if isinstance(config, dict) else {}
        symbols = universe.get("symbols", []) if isinstance(universe, dict) else []
        benchmark = data.get("benchmark", {}) if isinstance(data, dict) else {}
        signals = config.get("signals", {}) if isinstance(config, dict) else {}
        fill_model = config.get("fill_model", {}) if isinstance(config, dict) else {}
        time_summary = strategy_time_summary(data)
        return {
            "strategy_id": (
                config.get("metadata", {}).get("strategy_id")
                if isinstance(config.get("metadata"), dict)
                else registry_entry.get("strategy_id")
            ),
            "display_label": registry_entry.get("display_label"),
            "symbol": registry_entry.get("symbol"),
            **time_summary,
            "strategy_mode_id": platform.get("strategy_mode_id"),
            "strategy_profile_id": platform.get("strategy_profile_id"),
            "workflow_id": platform.get("workflow_id"),
            "asset_label": ", ".join(str(item) for item in symbols),
            "mode_label": self._title(platform.get("strategy_profile_id")),
            "workflow_label": self._title(platform.get("workflow_id")),
            "entry_rule": self._render_rule(signals.get("entry")),
            "exit_rule": self._render_exit_rule(fill_model.get("actions")),
            "parameter_domain_label": ", ".join(
                str(key) for key in (config.get("parameter_domains", {}) or {})
            ),
            "execution_label": str(fill_model.get("timing") or ""),
            "cost_label": self._cost_label(fill_model.get("cost")),
            "logic_steps": self._strategy_logic_steps(config),
            "benchmark_label": (
                benchmark.get("label") or benchmark.get("symbol")
                if isinstance(benchmark, dict)
                else str(benchmark or "")
            ),
            **position_decision_labels(signals),
            **perpetual_execution_labels(config),
        }

    @classmethod
    def _strategy_logic_steps(cls, config: Any) -> list[Dict[str, str]]:
        """Project executable config into complete, ordered strategy semantics."""

        if not isinstance(config, dict):
            return []
        steps: list[Dict[str, str]] = []
        universe = config.get("universe")
        if isinstance(universe, dict) and universe.get("symbols"):
            steps.append(
                {
                    "kind": "Universe",
                    "label": "Tradable universe",
                    "detail": ", ".join(str(value) for value in universe["symbols"]),
                }
            )
        computed_fields = config.get("computed_fields")
        if isinstance(computed_fields, list):
            for field in computed_fields:
                if not isinstance(field, dict) or not field.get("name"):
                    continue
                steps.append(
                    {
                        "kind": "Indicator",
                        "label": str(field["name"]),
                        "detail": cls._render_config_value(
                            {
                                key: value
                                for key, value in field.items()
                                if key != "name"
                            }
                        ),
                    }
                )
        signals = config.get("signals")
        if isinstance(signals, dict):
            for name, rule in signals.items():
                if rule:
                    steps.append(
                        {
                            "kind": "Signal",
                            "label": str(name),
                            "detail": cls._render_config_value(rule),
                        }
                    )
        for section, kind in (
            ("selection", "Selection"),
            ("allocation", "Allocation"),
            ("rebalance", "Rebalance"),
        ):
            value = config.get(section)
            if isinstance(value, dict) and value:
                steps.append(
                    {
                        "kind": kind,
                        "label": section,
                        "detail": cls._render_config_value(value),
                    }
                )
        fill_model = config.get("fill_model")
        if isinstance(fill_model, dict):
            execution_model = {
                key: fill_model[key]
                for key in ("timing", "price", "position_policy")
                if key in fill_model
            }
            if execution_model:
                steps.append(
                    {
                        "kind": "Execution",
                        "label": "Execution model",
                        "detail": cls._render_config_value(execution_model),
                    }
                )
            for index, action in enumerate(fill_model.get("actions") or [], start=1):
                if isinstance(action, dict):
                    steps.append(
                        {
                            "kind": "Action",
                            "label": f"Execution {index}",
                            "detail": cls._render_timeline_action(action, config),
                        }
                    )
            cost = fill_model.get("cost")
            if isinstance(cost, dict) and cost:
                steps.append(
                    {
                        "kind": "Costs",
                        "label": "Trading costs",
                        "detail": cls._render_config_value(cost),
                    }
                )
        perpetual_labels = perpetual_execution_labels(config)
        if perpetual_labels:
            steps.append({"kind": "Costs", "label": "Trading costs",
                          "detail": perpetual_labels['cost_label']})
        risk = config.get("risk")
        if isinstance(risk, dict) and risk:
            steps.append(
                {
                    "kind": "Risk",
                    "label": "Risk controls",
                    "detail": cls._render_config_value(risk),
                }
            )
        parameters = config.get("parameter_domains")
        if isinstance(parameters, dict) and parameters:
            steps.append(
                {
                    "kind": "Parameters",
                    "label": "Search domains",
                    "detail": cls._render_config_value(parameters),
                }
            )
        return steps

    @classmethod
    def _render_timeline_action(
        cls, action: Dict[str, Any], config: Dict[str, Any]
    ) -> str:
        signal = str(action.get("signal") or "").strip()
        price = str(action.get("price") or "").strip()
        offset = action.get("offset_bars")
        if isinstance(offset, dict) and offset.get("param_ref"):
            timing = f"{offset['param_ref']} bars after signal at {price}"
        elif offset == 0 and signal == "rebalance":
            timing = (
                f"current session {price} (pre-scheduled initialization or rebalance)"
            )
        elif offset == 0 and timeline_action_is_pre_session_known(action, config):
            timing = f"current session {price} (calendar event known before session)"
        elif isinstance(offset, (int, float)):
            timing = f"{int(offset)} bar{'s' if int(offset) != 1 else ''} after signal at {price}"
        else:
            timing = price

        parts = [f"signal: {signal}", f"execution timing: {timing}"]
        action_name = action.get("action")
        if action_name:
            parts.append(f"action: {str(action_name).replace('_', ' ')}")
        weights = action.get("weights")
        if isinstance(weights, dict):
            parts.append(
                "weights: "
                + ", ".join(
                    f"{symbol} {float(weight):.0%}"
                    for symbol, weight in weights.items()
                )
            )
        return "; ".join(parts)

    @classmethod
    def _render_config_value(cls, value: Any) -> str:
        if isinstance(value, dict):
            if set(value) == {"param_ref"}:
                return f"parameter {value['param_ref']}"
            parts = []
            for key, item in value.items():
                if key == "weights" and isinstance(item, dict):
                    rendered = ", ".join(
                        f"{symbol} {float(weight):.0%}"
                        for symbol, weight in item.items()
                    )
                else:
                    rendered = cls._render_config_value(item)
                parts.append(f"{str(key).replace('_', ' ')}: {rendered}")
            return "; ".join(parts)
        if isinstance(value, list):
            return ", ".join(cls._render_config_value(item) for item in value)
        if isinstance(value, bool):
            return "yes" if value else "no"
        return str(value).replace("_", " ")

    @staticmethod
    def _render_rule(value: Any) -> str:
        if not isinstance(value, dict):
            return ""
        field = str(value.get("field") or "")
        operation = str(value.get("op") or "").replace("_", " ")
        target = value.get("value")
        if isinstance(target, dict) and target.get("param_ref"):
            target = target["param_ref"]
        return " ".join(
            str(item) for item in (field, operation, target) if item not in (None, "")
        )

    @classmethod
    def _render_exit_rule(cls, actions: Any) -> str:
        if not isinstance(actions, list):
            return ""
        for action in reversed(actions):
            if not isinstance(action, dict):
                continue
            offset = action.get("offset_bars")
            if isinstance(offset, dict) and offset.get("param_ref"):
                offset = offset["param_ref"]
            if offset in (None, ""):
                continue
            weights = action.get("weights", {})
            target = (
                ", ".join(
                    f"{asset}={float(weight):.0%}" for asset, weight in weights.items()
                )
                if isinstance(weights, dict)
                else ""
            )
            return f"after {offset} bars -> {target}".strip()
        return ""

    @staticmethod
    def _cost_label(value: Any) -> str:
        if not isinstance(value, dict):
            return ""
        return ", ".join(f"{key}={amount}" for key, amount in value.items())

    @staticmethod
    def _title(value: Any) -> str:
        return str(value or "").replace("_", " ").strip().title()

    @staticmethod
    def _records(frame: pd.DataFrame) -> list[Dict[str, Any]]:
        sanitized = frame.astype(object).where(pd.notna(frame), None)
        return [
            {str(key): value for key, value in row.items()}
            for row in sanitized.to_dict("records")
        ]

    def _validated_canonical_source(self, plot_bundle: Dict[str, Any]) -> Path:
        for raw_path in plot_bundle.get("artifact_source_refs", []):
            path = Path(str(raw_path))
            if path.suffix.lower() != ".json" or not io_is_file(path):
                continue
            payload = self._read_json(path, {})
            if (
                isinstance(payload, dict)
                and payload.get("schema_version") == "canonical_result_bundle.v1"
                and isinstance(payload.get("validation"), dict)
                and payload["validation"].get("status") == "valid"
                and payload.get("result_hashes") == plot_bundle.get("source_hashes")
            ):
                return path
        raise ValueError(
            "PlotBundle does not reference a matching validated canonical result"
        )

    @staticmethod
    def _validate_plot_bundle(payload: Any) -> None:
        if (
            not isinstance(payload, dict)
            or payload.get("schema_version") != "plot_bundle.v1"
        ):
            raise ValueError("metrics overview requires PlotBundle.v1")
        if payload.get("contract_id") != "lo2cin4bt.plot_bundle.v1":
            raise ValueError("PlotBundle contract_id is invalid")
        if not isinstance(payload.get("series"), list) or not payload["series"]:
            raise ValueError("PlotBundle series is empty")
        hashes = payload.get("source_hashes")
        if (
            not isinstance(hashes, list)
            or not hashes
            or any(len(str(value)) != 64 for value in hashes)
        ):
            raise ValueError("PlotBundle source hashes are invalid")

    @staticmethod
    def _metric_row(metric_row: Dict[str, Any]) -> Dict[str, Any]:
        candidate_id = validate_canonical_candidate_id(metric_row.get("Backtest_id"))
        row: Dict[str, Any] = {
            "backtest_id": candidate_id,
            "label": candidate_id,
            "label_source": "rust_metrics_contract",
            "strategy_id": candidate_id,
            "semantic_combo": {},
            "semantic_fields": [],
            "date_range_start": metric_row.get("Date_start"),
            "date_range_end": metric_row.get("Date_end"),
            "last_trade_time": None,
            "annualization": copy.deepcopy(metric_row.get("Annualization")),
        }
        if metric_row.get('result_type') == 'usdt_perpetual':
            row.update(result_type='usdt_perpetual', closed_cycle_count=metric_row.get('Closed_cycle_count'),
                closed_cycle_win_rate=metric_row.get('Closed_cycle_win_rate'),
                closed_cycle_win_rate_reason=metric_row.get('Closed_cycle_win_rate_reason', 'not_generated'), fill_count=metric_row.get('Fill_count'),
                closed_trade_statistics_available=metric_row.get('Closed_trade_statistics_available'))
        for public_key, rust_key in METRIC_KEYS.items():
            row[public_key] = MetricsContractPayloadService._finite(
                metric_row.get(rust_key)
            )
        if row["trade_count"] is not None:
            row["trade_count"] = int(row["trade_count"])
        for public_key, rust_key in (
            ("projected_session_count", "Projected_session_count"),
            (
                "projected_return_interval_count",
                "Projected_return_interval_count",
            ),
        ):
            value = MetricsContractPayloadService._finite(metric_row.get(rust_key))
            row[public_key] = int(value) if value is not None else None
        return row

    def _perpetual_annualization(self, run_id, rows, canonical, plot):
        """Bind metrics to committed native summaries through the original index."""
        if not any(isinstance(row, dict) and row.get('result_type') == 'usdt_perpetual' for row in rows):
            return None
        if any(not isinstance(row, dict) or row.get('result_type') != 'usdt_perpetual' for row in rows):
            raise ValueError('perpetual_metrics: mixed result models')
        from .payloads import AppPayloadService
        from .perpetual_detail_contract import PerpetualDetailContractService
        metadata = AppPayloadService(self.registry.repo_root, self.registry).load_committed_candidate_index_metadata(run_id)
        reader = PerpetualDetailContractService(self.registry)
        candidates = {row['strategy_id']: row['run_validation']['result_validation']['result_hash']
            for row in canonical.get('candidates', [])}
        ids = [row['Backtest_id'] for row in rows]
        if len(set(ids)) != len(ids) or set(ids) != {item['series_id'] for item in plot['series']} or set(ids) != set(candidates):
            raise ValueError('perpetual_metrics: candidate/plot coverage differs')
        basis = None
        for row in rows:
            native = reader.load_summary(run_id, row['Backtest_id'], metadata=metadata)['summary']
            from metricstracker.MetricsArtifactWriter_metricstracker import _perpetual_closed_cycle_scalars
            cycle_scalars = _perpetual_closed_cycle_scalars({'summary': native})
            if (any(row.get(key, 'not_generated' if key.endswith('_reason') else None) != value
                    for key, value in cycle_scalars.items())
                or (row.get('Closed_cycle_count') is not None and type(row['Closed_cycle_count']) is not int)
                or isinstance(row.get('Closed_cycle_win_rate'), bool)):
                raise ValueError('perpetual_metrics: committed closed cycle metadata differs')
            performance = native['performance']
            if (not isinstance(performance, dict) or row.get('Perpetual_performance') != performance
                or any(row.get(key) != value for key, value in performance.items())
                or row.get('Metrics_kernel') != 'rust_perpetual_nav_performance.v1'
                or row.get('Native_result_hash') != candidates[row['Backtest_id']]
                or row.get('Native_result_hash') not in plot['source_hashes']
                or row.get('Trade_count') is not None
                or row.get('Fill_count') != native['actual_fills']
                or row.get('Closed_trade_statistics_available') != native['closed_trade_statistics_available']):
                raise ValueError('perpetual_metrics: native metrics identity differs')
            current = dict(schema_version='perpetual_nav_annualization.v1',
                basis='shared_account_source_availability', projection_policy=performance['valuation_projection'],
                periods_per_year=performance['periods_per_year'], risk_free_rate_annual=performance['risk_free_rate_annual'])
            if basis is not None and current != basis:
                raise ValueError('perpetual_metrics: inconsistent time basis')
            basis = current
        return self._annualization_contract([{'Annualization': basis}])

    @staticmethod
    def _annualization_contract(metadata_rows: list[Any]) -> Dict[str, Any]:
        contracts = [
            row.get("Annualization") for row in metadata_rows if isinstance(row, dict)
        ]
        if (
            len(contracts) != len(metadata_rows)
            or not contracts
            or any(not isinstance(contract, dict) for contract in contracts)
        ):
            raise ValueError(
                "metrics overview requires canonical Rust Annualization metadata"
            )
        expected = contracts[0]
        if not isinstance(expected, dict):
            raise ValueError(
                "metrics overview requires canonical Rust Annualization metadata"
            )
        if any(contract != expected for contract in contracts):
            raise ValueError(
                "metrics overview requires one consistent Annualization contract"
            )
        legacy_basis = (expected.get('schema_version') == 'metrics_annualization.v1'
            and expected.get('basis') == 'session_close_projection'
            and expected.get('projection_policy') == 'last_accepted_equity_per_session')
        perpetual_basis = (expected.get('schema_version') == 'perpetual_nav_annualization.v1'
            and expected.get('basis') == 'shared_account_source_availability'
            and expected.get('projection_policy') == 'last_account_equity_per_source_session_with_opening_cash_anchor.v1')
        if not (legacy_basis or perpetual_basis):
            raise ValueError("metrics overview Annualization contract is invalid")
        periods_per_year = MetricsContractPayloadService._finite(
            expected.get("periods_per_year")
        )
        risk_free_rate = MetricsContractPayloadService._finite(
            expected.get("risk_free_rate_annual")
        )
        if periods_per_year is None or periods_per_year <= 0 or risk_free_rate is None:
            raise ValueError("metrics overview Annualization values are invalid")
        return copy.deepcopy(expected)

    def _artifact_path(self, run_id: str, artifact_type: str) -> Optional[Path]:
        manifest = self.registry.load_artifact_manifest(run_id)
        for item in manifest.get("artifacts", []) if isinstance(manifest, dict) else []:
            if isinstance(item, dict) and item.get("artifact_type") == artifact_type:
                return self.registry.verified_artifact_path(run_id, item)
        return None

    @staticmethod
    def _finite(value: Any) -> Optional[float]:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        return parsed if math.isfinite(parsed) else None

    @staticmethod
    def _sort_value(value: Any) -> float:
        parsed = MetricsContractPayloadService._finite(value)
        return parsed if parsed is not None else float("-inf")

    @staticmethod
    def _read_json(path: Path, default: Any) -> Any:
        if not io_is_file(path):
            return default
        try:
            return json.loads(io_read_text(path, encoding="utf-8-sig"))
        except (OSError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError(f"Unable to read JSON artifact {path}: {exc}") from exc
