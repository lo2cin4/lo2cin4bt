from __future__ import annotations

import copy
import json
import re
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd

from app.api.metrics_contract_payload import METRICS_OVERVIEW_SCHEMA_VERSION
from backtester.EngineRequest_backtester import validate_canonical_candidate_id
from .payload_support import (
    CATEGORY_MAP,
    PARAMETER_HEATMAP_SCHEMA_VERSION,
)

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _ParameterMatrixMixin:
    def _portfolio_strategy_summary(
        self, run_id: str, metadata: Dict[str, Any]
    ) -> Dict[str, Any]:
        base = self._strategy_summary(run_id)
        config = (
            metadata.get("config", {})
            if isinstance(metadata.get("config"), dict)
            else {}
        )
        universe = (
            config.get("universe", {})
            if isinstance(config.get("universe"), dict)
            else {}
        )
        rebalance = (
            config.get("rebalance", {})
            if isinstance(config.get("rebalance"), dict)
            else {}
        )
        selection = (
            config.get("selection", {})
            if isinstance(config.get("selection"), dict)
            else {}
        )
        allocation = (
            config.get("allocation", {})
            if isinstance(config.get("allocation"), dict)
            else {}
        )
        benchmark = (
            config.get("benchmark", {})
            if isinstance(config.get("benchmark"), dict)
            else {}
        )
        benchmark_label = (
            benchmark.get("label")
            or benchmark.get("symbol")
            or base.get("benchmark_label")
            or ""
        )
        source_config = self._source_strategy_config(run_id)
        source_platform = (
            source_config.get("platform", {})
            if isinstance(source_config.get("platform"), dict)
            else {}
        )
        display_rules = self._strategy_rule_display_overrides(source_config, config)
        strategy_mode_id = str(
            config.get("strategy_mode_id")
            or source_platform.get("strategy_mode_id")
            or base.get("strategy_mode_id")
            or "multi_asset_portfolio"
        ).strip()
        strategy_profile_id = str(
            config.get("strategy_profile_id")
            or source_platform.get("strategy_profile_id")
            or base.get("strategy_profile_id")
            or ""
        ).strip()
        strategy_preset_id = str(
            config.get("strategy_preset_id")
            or source_platform.get("strategy_preset_id")
            or base.get("strategy_preset_id")
            or ""
        ).strip()
        parameter_domains = (
            config.get("parameter_domains", {})
            if isinstance(config.get("parameter_domains"), dict)
            else {}
        )
        symbols = (
            universe.get("symbols", [])
            if isinstance(universe.get("symbols"), list)
            else []
        )
        trigger = (
            rebalance.get("trigger", {})
            if isinstance(rebalance.get("trigger"), dict)
            else {}
        )
        workflow_id = "parameter_matrix" if parameter_domains else "single_backtest"
        if parameter_domains:
            selection_label = self._render_parameter_domains(parameter_domains)
        elif allocation.get("method") in {
            "fixed_weight",
            "fixed_weights",
            "static_weight",
            "static_weights",
        }:
            selection_label = "fixed weights"
        elif isinstance(config.get("signals"), dict) and config.get("signals", {}).get(
            "entry"
        ):
            selection_label = self._render_parameter_domains({})
        else:
            selection_label = (
                f"rank_by={selection.get('rank_by', '-')}; "
                f"top_n={selection.get('top_n', '-')}; "
                f"position_limit={allocation.get('position_limit', '-')}"
            )
        base.update(
            {
                "strategy_id": metadata.get("strategy_id")
                or config.get("strategy_id")
                or base.get("strategy_id"),
                "name": metadata.get("strategy_id")
                or config.get("strategy_id")
                or base.get("name"),
                "asset_label": ", ".join(str(item) for item in symbols)
                if symbols
                else base.get("asset_label", "Multi-asset"),
                "strategy_mode_id": strategy_mode_id,
                "strategy_profile_id": strategy_profile_id,
                "strategy_preset_id": strategy_preset_id,
                "mode_label": display_rules.get("mode_label")
                or self._render_strategy_identity_label(
                    strategy_profile_id=strategy_profile_id,
                    strategy_preset_id=strategy_preset_id,
                    strategy_mode_id=strategy_mode_id,
                )
                or "Multi-asset portfolio",
                "workflow_label": self._workflow_label(workflow_id),
                "workflow_id": workflow_id,
                "entry_rule": display_rules.get("entry_rule")
                or self._render_normalized_entry_rule(
                    config.get("signals", {}), selection, rebalance
                )
                or f"Rebalance on {trigger.get('op', 'calendar trigger')}",
                "exit_rule": display_rules.get("exit_rule")
                or self._render_normalized_exit_rule(
                    config.get("signals", {}), rebalance, allocation
                )
                or "Replaced or resized at next rebalance",
                "parameter_domains": parameter_domains,
                "parameter_domain_label": display_rules.get("parameter_domain_label")
                or selection_label,
                "benchmark_label": benchmark_label,
                "source": "multi_asset_portfolio_config",
            }
        )
        return base

    def ensure_parameter_matrix_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
    ) -> Path:
        payload = self._build_parameter_matrix_payload(run_id, force=force)
        path = self._chart_path(run_id, "parameter_heatmap_payload.json")
        self._write_json(path, payload)
        return path

    def build_parameter_matrix_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
        ranking_config_override: Optional[Dict[str, Any]] = None,
        acceptance_config_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        return self._build_parameter_matrix_payload(
            run_id,
            force=force,
            ranking_config_override=ranking_config_override,
            acceptance_config_override=acceptance_config_override,
        )

    def load_persisted_parameter_matrix_payload(self, run_id: str) -> Dict[str, Any]:
        """Load the run-scoped matrix snapshot without rebuilding it."""

        path = self._chart_path(run_id, "parameter_heatmap_payload.json")
        if not path.is_file():
            raise FileNotFoundError(
                f"persisted parameter matrix payload not found for run {run_id}"
            )
        payload = self._load_json(path, {})
        if (
            not isinstance(payload, dict)
            or payload.get("schema_version") != PARAMETER_HEATMAP_SCHEMA_VERSION
        ):
            raise ValueError("persisted parameter matrix payload is stale or invalid")
        return payload

    def _build_parameter_matrix_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
        ranking_config_override: Optional[Dict[str, Any]] = None,
        acceptance_config_override: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        path = self._chart_path(run_id, "parameter_heatmap_payload.json")
        if (
            path.exists()
            and not force
            and ranking_config_override is None
            and acceptance_config_override is None
        ):
            cached_payload = self._load_json(path, {})
            if (
                isinstance(cached_payload, dict)
                and cached_payload.get("schema_version")
                == PARAMETER_HEATMAP_SCHEMA_VERSION
            ):
                return cached_payload
        matrix_summary_path, matrix_summary = self._load_portfolio_matrix_summary(
            run_id
        )
        has_portfolio_matrix_rows = (
            matrix_summary_path is not None
            and isinstance(matrix_summary, dict)
            and isinstance(matrix_summary.get("rows"), list)
            and bool(matrix_summary.get("rows"))
        )
        # Parameter review reuses the strict Rust-backed metrics contract. A
        # summary-only matrix reads its canonical matrix summary artifact.
        try:
            from app.api.metrics_contract_payload import MetricsContractPayloadService

            overview_path = MetricsContractPayloadService(self.registry).ensure(run_id)
            overview = self._load_json(overview_path, {})
        except (FileNotFoundError, ValueError):
            if not has_portfolio_matrix_rows:
                raise
            assert matrix_summary_path is not None
            overview_path = matrix_summary_path
            overview = {
                "schema_version": METRICS_OVERVIEW_SCHEMA_VERSION,
                "artifact_type": "multi_asset_portfolio_matrix_bundle",
                "result_type": "portfolio",
                "rows": matrix_summary.get("rows", []),
            }
        rows = overview.get("rows", []) if isinstance(overview, dict) else []
        if not rows:
            if has_portfolio_matrix_rows:
                rows = matrix_summary.get("rows", [])
                if isinstance(overview, dict):
                    overview["rows"] = rows
            if not rows:
                raise FileNotFoundError(
                    "metrics overview rows missing for parameter matrix payload"
                )
        strategy_summary = self._parameter_strategy_summary(run_id, overview)
        execution_plan_path = self._snapshot_path(run_id, "execution_plan.json")
        if has_portfolio_matrix_rows:
            payload = self._build_portfolio_parameter_matrix_payload(
                run_id=run_id,
                overview=overview,
                overview_path=overview_path,
                ranking_config_override=ranking_config_override,
                acceptance_config_override=acceptance_config_override,
            )
            payload["schema_version"] = PARAMETER_HEATMAP_SCHEMA_VERSION
            payload["generated_at"] = self._now_iso()
            payload["strategy_summary"] = strategy_summary
            return payload
        if not execution_plan_path.exists():
            payload = self._build_no_parameter_matrix_payload(
                run_id=run_id,
                overview=overview,
                overview_path=overview_path,
                reason=(
                    "No parameter domain is available for this run. "
                    "Parameter Research only applies to runs with at least two varied parameters."
                ),
                result_type=str(overview.get("result_type") or "single_asset"),
                artifact_type=str(overview.get("artifact_type") or ""),
            )
            payload["strategy_summary"] = strategy_summary
            return payload

        plan = self._load_json(execution_plan_path, {})
        index_map = self._load_backtest_index_map(run_id)
        param_axes = [
            axis.get("name") for axis in plan.get("param_axes", []) if axis.get("name")
        ]
        matrix_rows: List[Dict[str, Any]] = []
        sorted_rows = sorted(
            rows,
            key=lambda item: item.get("sharpe") or float("-inf"),
            reverse=True,
        )
        for rank, row in enumerate(sorted_rows, start=1):
            backtest_id = validate_canonical_candidate_id(row.get("backtest_id"))
            combo = index_map.get(backtest_id)
            if not isinstance(combo, dict):
                raise ValueError(
                    f"Parameter Matrix result index is missing candidate {backtest_id}"
                )
            strategy_id = validate_canonical_candidate_id(combo.get("strategy_id"))
            if strategy_id != backtest_id:
                raise ValueError(
                    "Parameter Matrix result index strategy_id does not match backtest_id"
                )
            payload_row: Dict[str, Any] = dict(row)
            payload_row["rank"] = rank
            payload_row["semantic_combo"] = combo.get("semantic_combo", {})
            payload_row["strategy_id"] = strategy_id
            payload_row["strategy_display_label"] = combo.get(
                "strategy_display_label"
            ) or row.get("label")
            matrix_rows.append(payload_row)

        if len(param_axes) < 2:
            param_axes = self._infer_param_axes(matrix_rows)
        if len(param_axes) < 2:
            payload = self._build_no_parameter_matrix_payload(
                run_id=run_id,
                overview=overview,
                overview_path=overview_path,
                reason=(
                    "This run does not expose enough varied semantic parameters for Parameter Research. "
                    "Open the Backtests tab to review the fixed strategy result."
                ),
                result_type=str(overview.get("result_type") or "single_asset"),
                artifact_type=str(overview.get("artifact_type") or ""),
            )
            payload["strategy_summary"] = strategy_summary
            return payload

        future_live_search_config = self._load_future_live_search_config(run_id)
        ranking_config = copy.deepcopy(future_live_search_config.get("ranking") or {})
        acceptance_config = copy.deepcopy(
            future_live_search_config.get("acceptance") or {}
        )
        if isinstance(ranking_config_override, dict) and ranking_config_override:
            ranking_config = self._deep_merge(ranking_config, ranking_config_override)
        if isinstance(acceptance_config_override, dict):
            acceptance_config = self._deep_merge(
                acceptance_config, acceptance_config_override
            )
        payload = self.heatmap_builder.build_payload(
            run_id=run_id,
            rows=matrix_rows,
            param_axes=param_axes,
            ranking_config=ranking_config,
            acceptance_config=acceptance_config,
        )
        payload["schema_version"] = PARAMETER_HEATMAP_SCHEMA_VERSION
        payload["generated_at"] = self._now_iso()
        payload["future_live_search_config"] = future_live_search_config
        payload["strategy_summary"] = strategy_summary
        payload["artifact_source_refs"] = [str(execution_plan_path), str(overview_path)]
        if future_live_search_config.get("config_path"):
            payload["artifact_source_refs"].append(
                str(future_live_search_config["config_path"])
            )
        return payload

    def _build_no_parameter_matrix_payload(
        self,
        *,
        run_id: str,
        overview: Dict[str, Any],
        overview_path: Path,
        reason: str,
        result_type: str,
        artifact_type: str,
    ) -> Dict[str, Any]:
        rows = overview.get("rows", []) if isinstance(overview, dict) else []
        return {
            "schema_version": PARAMETER_HEATMAP_SCHEMA_VERSION,
            "contract_id": "lo2cin4bt-app-parameter-heatmap-payload-v2",
            "run_id": run_id,
            "availability": "no_parameter_domain",
            "reason": reason,
            "result_type": result_type,
            "artifact_type": artifact_type,
            "rows": [],
            "source_row_count": len(rows) if isinstance(rows, list) else 0,
            "shortlist_rows": [],
            "cluster_summary": [],
            "parameter_importance": [],
            "study_summary": {
                "sampler": "not_applicable",
                "mode": "not_applicable",
                "objective": "",
                "n_trials": 0,
                "n_startup_trials": 0,
                "completed_trials": 0,
                "pruned_trials": 0,
                "best_robust_score": None,
                "accepted_candidate_count": 0,
                "cluster_count": 0,
                "warnings": ["no_parameter_domain"],
            },
            "objectives": [],
            "param_axes": [],
            "default_x_axis": "",
            "default_y_axis": "",
            "aggregation_modes": [],
            "reduction_modes": [],
            "axis_values": {},
            "search_source_options": [],
            "default_search_source": "all_existing_results",
            "ml_search_status": "not_applicable",
            "selected_representative_mode": "",
            "future_live_search_config": {
                "label": "No parameter domain",
                "mode": "not_applicable",
                "note": reason,
            },
            "artifact_source_refs": [str(overview_path)],
            "generated_at": self._now_iso(),
        }

    def _build_portfolio_parameter_matrix_payload(
        self,
        *,
        run_id: str,
        overview: Dict[str, Any],
        overview_path: Path,
        ranking_config_override: Optional[Dict[str, Any]],
        acceptance_config_override: Optional[Dict[str, Any]],
    ) -> Dict[str, Any]:
        matrix_summary_path, matrix_summary = self._load_portfolio_matrix_summary(
            run_id
        )
        rows = (
            matrix_summary.get("rows", [])
            if isinstance(matrix_summary, dict)
            and isinstance(matrix_summary.get("rows"), list)
            else overview.get("rows", [])
            if isinstance(overview, dict)
            else []
        )
        source_path = matrix_summary_path or overview_path
        matrix_rows: List[Dict[str, Any]] = []
        sorted_rows = sorted(
            rows,
            key=lambda item: item.get("sharpe") or float("-inf"),
            reverse=True,
        )
        for rank, row in enumerate(sorted_rows, start=1):
            combo = row.get("semantic_combo", {}) if isinstance(row, dict) else {}
            payload_row = dict(row)
            payload_row["rank"] = rank
            payload_row["semantic_combo"] = combo if isinstance(combo, dict) else {}
            payload_row["strategy_display_label"] = row.get("label")
            matrix_rows.append(payload_row)
        param_axes = self._infer_param_axes(matrix_rows)
        if len(param_axes) < 2:
            if len(param_axes) == 1 and len(matrix_rows) > 1:
                return self._build_table_only_parameter_matrix_payload(
                    run_id=run_id,
                    rows=matrix_rows,
                    param_axes=param_axes,
                    overview_path=source_path,
                    result_type="portfolio",
                    artifact_type=str(
                        overview.get("artifact_type", "multi_asset_portfolio_backtest")
                    ),
                )
            return self._build_no_parameter_matrix_payload(
                run_id=run_id,
                overview=overview,
                overview_path=overview_path,
                reason=(
                    "No varied portfolio parameter domain is available for this run. "
                    "Fixed portfolios and single-policy portfolio runs should be reviewed in Backtests."
                ),
                result_type="portfolio",
                artifact_type=str(
                    overview.get("artifact_type", "multi_asset_portfolio_backtest")
                ),
            )
        ranking_config = copy.deepcopy(ranking_config_override or {})
        acceptance_config = copy.deepcopy(acceptance_config_override or {})
        payload = self.heatmap_builder.build_payload(
            run_id=run_id,
            rows=matrix_rows,
            param_axes=param_axes,
            ranking_config=ranking_config,
            acceptance_config=acceptance_config,
        )
        # The heatmap builder intentionally projects ranking fields.  Preserve
        # the canonical detail route fields as well so a matrix row remains
        # able to open its persisted shared-columnar candidate detail.
        source_rows = {
            str(row.get("backtest_id") or ""): row
            for row in matrix_rows
            if isinstance(row, dict)
        }
        for payload_row in payload.get("rows", []):
            if not isinstance(payload_row, dict):
                continue
            source_row = source_rows.get(str(payload_row.get("backtest_id") or ""))
            if not isinstance(source_row, dict):
                continue
            for field in ("candidate_detail_artifact", "candidate_detail_locator"):
                if field in source_row:
                    payload_row[field] = source_row[field]
        payload["result_type"] = "portfolio"
        payload["artifact_type"] = overview.get(
            "artifact_type", "multi_asset_portfolio_backtest"
        )
        payload["future_live_search_config"] = {
            "label": "Portfolio parameter matrix",
            "source_filename": source_path.name,
            "mode": "post_run_review",
            "note": (
                "Derived from portfolio matrix summary rows."
                if matrix_summary_path is not None
                else "Derived from multi-asset portfolio variants inside the selected metrics run."
            ),
        }
        payload["artifact_source_refs"] = [str(source_path)]
        if source_path != overview_path:
            payload["artifact_source_refs"].append(str(overview_path))
        if matrix_summary_path is not None:
            shared_metadata = matrix_summary.get("shared_artifact_metadata")
            if isinstance(shared_metadata, dict):
                payload["shared_artifact_metadata"] = copy.deepcopy(shared_metadata)
            materialization_summary = self._matrix_row_materialization_summary(
                matrix_rows
            )
            payload["matrix_summary"] = {
                "schema_version": matrix_summary.get("schema_version"),
                "row_count": matrix_summary.get("row_count"),
                "variant_count": matrix_summary.get("variant_count"),
                "retained_result_count": matrix_summary.get("retained_result_count"),
                "compact_result_count": matrix_summary.get("compact_result_count"),
                "coverage": matrix_summary.get("coverage"),
                "materialization_summary": materialization_summary,
            }
        return payload

    def _parameter_strategy_summary(
        self, run_id: str, overview: Dict[str, Any]
    ) -> Dict[str, Any]:
        summary = (
            overview.get("strategy_summary") if isinstance(overview, dict) else None
        )
        if isinstance(summary, dict) and summary.get("asset_label"):
            return copy.deepcopy(summary)

        config = self._source_strategy_config(run_id)
        universe = config.get("universe", {}) if isinstance(config, dict) else {}
        symbols = universe.get("symbols", []) if isinstance(universe, dict) else []
        platform = config.get("platform", {}) if isinstance(config, dict) else {}
        return {
            "asset_label": ", ".join(
                str(symbol).strip().upper() for symbol in symbols if str(symbol).strip()
            ),
            "display_label": (
                platform.get("display_label") if isinstance(platform, dict) else ""
            ),
        }

    @staticmethod
    def _matrix_row_materialization_summary(
        rows: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        counts: Dict[str, int] = {}
        for row in rows:
            materialization = (
                str((row or {}).get("result_materialization") or "unknown").strip()
                or "unknown"
            )
            counts[materialization] = counts.get(materialization, 0) + 1
        return {
            "full_count": counts.get("full", 0),
            "summary_only_count": counts.get("summary_only", 0),
            "other_count": sum(
                count
                for key, count in counts.items()
                if key not in {"full", "summary_only"}
            ),
            "has_summary_only_rows": counts.get("summary_only", 0) > 0,
            "counts": counts,
        }

    def _load_portfolio_matrix_summary(
        self, run_id: str
    ) -> tuple[Optional[Path], Dict[str, Any]]:
        candidate_paths = list(
            self._artifact_paths(run_id, "portfolio_matrix_summary_json")
        )
        manifest_paths = [
            path
            for path in self._artifact_paths(run_id, "portfolio_metadata_json")
            if "portfolio_matrix_summary" in path.name.lower()
            or "portfolio-matrix-summary" in path.name.lower()
        ]
        candidate_paths.extend(manifest_paths)
        seen: set[Path] = set()
        for path in candidate_paths:
            if path in seen:
                continue
            seen.add(path)
            payload = self._load_json(path, {})
            if (
                isinstance(payload, dict)
                and payload.get("schema_version") == "portfolio_matrix_summary.v1"
                and isinstance(payload.get("rows"), list)
            ):
                return path, payload
        return None, {}

    def _build_table_only_parameter_matrix_payload(
        self,
        *,
        run_id: str,
        rows: List[Dict[str, Any]],
        param_axes: List[str],
        overview_path: Path,
        result_type: str,
        artifact_type: str,
    ) -> Dict[str, Any]:
        values = sorted(
            {
                str((row.get("semantic_combo") or {}).get(param_axes[0]))
                for row in rows
                if isinstance(row.get("semantic_combo"), dict)
                and (row.get("semantic_combo") or {}).get(param_axes[0]) is not None
            }
        )
        return {
            "schema_version": PARAMETER_HEATMAP_SCHEMA_VERSION,
            "contract_id": "lo2cin4bt-app-parameter-heatmap-payload-v2",
            "run_id": run_id,
            "availability": "table_only_single_axis",
            "reason": "This run varies one parameter axis, so it is shown as ranked candidates rather than a two-axis heatmap.",
            "result_type": result_type,
            "artifact_type": artifact_type,
            "rows": rows,
            "source_row_count": len(rows),
            "shortlist_rows": rows[: min(20, len(rows))],
            "cluster_summary": [],
            "parameter_importance": [],
            "study_summary": {
                "sampler": "post_run_review",
                "mode": "single_axis_parameter_review",
                "objective": "sharpe",
                "n_trials": len(rows),
                "n_startup_trials": 0,
                "completed_trials": len(rows),
                "pruned_trials": 0,
                "best_robust_score": rows[0].get("sharpe") if rows else None,
                "accepted_candidate_count": len(rows),
                "cluster_count": 0,
                "warnings": ["single_axis_table_only"],
            },
            "objectives": ["sharpe", "total_return", "cagr", "max_drawdown"],
            "param_axes": param_axes,
            "default_x_axis": param_axes[0] if param_axes else "",
            "default_y_axis": "",
            "aggregation_modes": ["ranked_table"],
            "reduction_modes": [],
            "axis_values": {param_axes[0]: values} if param_axes else {},
            "search_source_options": [],
            "default_search_source": "all_existing_results",
            "ml_search_status": "not_applicable",
            "selected_representative_mode": "ranked_table",
            "future_live_search_config": {
                "label": "Single-axis parameter review",
                "source_filename": "portfolio metrics artifacts",
                "mode": "post_run_review",
                "note": "Derived from variants that differ by one categorical parameter.",
            },
            "artifact_source_refs": [str(overview_path)],
            "generated_at": self._now_iso(),
        }

    def _portfolio_ohlc_by_asset(
        self,
        trades_df: pd.DataFrame,
        *,
        market_frames: Dict[str, pd.DataFrame],
    ) -> Dict[str, List[Dict[str, Any]]]:
        if trades_df.empty or "Asset" not in trades_df.columns:
            return {}
        open_frame = self._normalized_market_frame(market_frames.get("open"))
        high_frame = self._normalized_market_frame(market_frames.get("high"))
        low_frame = self._normalized_market_frame(market_frames.get("low"))
        close_frame = self._normalized_market_frame(market_frames.get("close"))
        if close_frame is None:
            return {}
        assets = [
            asset
            for asset in trades_df["Asset"]
            .dropna()
            .astype(str)
            .str.strip()
            .unique()
            .tolist()
            if asset
        ]
        output: Dict[str, List[Dict[str, Any]]] = {}
        for asset in assets:
            if asset not in close_frame.columns and len(close_frame.columns) != 1:
                continue
            series_rows: List[Dict[str, Any]] = []
            for timestamp in close_frame.index:
                open_source = open_frame if open_frame is not None else close_frame
                high_source = high_frame if high_frame is not None else close_frame
                low_source = low_frame if low_frame is not None else close_frame
                row = {
                    "time": self._to_iso(timestamp),
                    "open": self._market_price_at(open_source, timestamp, asset),
                    "high": self._market_price_at(high_source, timestamp, asset),
                    "low": self._market_price_at(low_source, timestamp, asset),
                    "close": self._market_price_at(close_frame, timestamp, asset),
                }
                if row["close"] is not None:
                    series_rows.append(row)
            if series_rows:
                output[asset] = series_rows
        return output

    def _portfolio_allocation_change_events(
        self, trades_df: pd.DataFrame
    ) -> pd.DataFrame:
        if trades_df.empty:
            return trades_df
        mask: pd.Series = pd.Series(False, index=trades_df.index, dtype=bool)
        if "Action" in trades_df.columns:
            actions = trades_df["Action"].astype(str).str.strip().str.lower()
            mask = mask | ~actions.isin({"", "hold", "noop", "no_op", "none"})
        if "Trade_delta" in trades_df.columns:
            delta = self._required_numeric_column(trades_df, "Trade_delta")
            mask = mask | (delta.abs() > 1e-12)
        if {"Before_weight", "Target_weight"}.issubset(trades_df.columns):
            before = self._required_numeric_column(trades_df, "Before_weight")
            target = self._required_numeric_column(trades_df, "Target_weight")
            mask = mask | ((target - before).abs() > 1e-12)
        filtered = trades_df.loc[mask].copy()
        if filtered.empty:
            return filtered
        return self._annotate_allocation_change_trade_side(filtered)

    def _annotate_allocation_change_trade_side(
        self,
        trades_df: pd.DataFrame,
    ) -> pd.DataFrame:
        if trades_df.empty:
            return trades_df
        frame = trades_df.copy()
        frame["Trade_side"] = None
        open_by_asset: Dict[str, Dict[str, Any]] = {}
        for index, row in frame.iterrows():
            record = row.to_dict()
            asset = str(record.get("Asset") or record.get("asset") or "").strip()
            if not asset:
                continue
            action = (
                str(record.get("Action") or record.get("action") or "").strip().lower()
            )
            before_weight = self._required_record_number(
                record,
                "Before_weight",
                "before_weight",
            )
            target_weight = self._required_record_number(
                record,
                "Target_weight",
                "target_weight",
            )
            is_entry = action in {
                "buy",
                "entry",
                "short",
                "new_short",
                "sell_short",
            } or (abs(before_weight) <= 1e-12 and abs(target_weight) > 1e-12)
            is_exit = action in {"exit", "sell", "close", "close_short", "cover"} or (
                abs(before_weight) > 1e-12 and abs(target_weight) <= 1e-12
            )
            side = (
                "short"
                if (
                    target_weight < 0.0
                    or action in {"short", "new_short", "sell_short"}
                )
                else "long"
            )
            if is_entry and not is_exit:
                frame.at[index, "Trade_side"] = side
                open_by_asset[asset] = record
                continue
            if not is_exit:
                continue
            entry = open_by_asset.pop(asset, None)
            if not isinstance(entry, dict):
                continue
            entry_target_weight = self._required_record_number(
                entry,
                "Target_weight",
                "target_weight",
            )
            trade_side = (
                "short"
                if (
                    entry_target_weight < 0.0
                    or str(entry.get("Action") or entry.get("action") or "")
                    .strip()
                    .lower()
                    in {"short", "new_short", "sell_short"}
                )
                else "long"
            )
            frame.at[index, "Trade_side"] = trade_side
        return frame

    @classmethod
    def _annotate_rebalance_event_display(
        cls,
        rebalance_df: pd.DataFrame,
        rebalance_trades_df: pd.DataFrame,
        *,
        timezone_label: str,
        row_key_kind: str,
    ) -> pd.DataFrame:
        if rebalance_df.empty or "Time" not in rebalance_df.columns:
            return rebalance_df
        if row_key_kind not in {"event_timestamp", "session_label"}:
            raise ValueError(
                "event display requires explicit event_timestamp or session_label row_key_kind"
            )
        if not str(timezone_label).strip():
            raise ValueError("event display requires an explicit timezone")
        frame = rebalance_df.copy()
        if row_key_kind == "session_label":
            frame["_event_key"] = pd.to_datetime(
                frame["Time"], errors="coerce"
            ).dt.normalize()
        else:
            frame["_event_key"] = pd.to_datetime(
                frame["Time"], errors="raise", utc=True
            )
        frame["_event_order"] = frame.groupby("_event_key", dropna=False).cumcount()
        if not rebalance_trades_df.empty and "Time" in rebalance_trades_df.columns:
            trades = rebalance_trades_df.copy()
            if row_key_kind == "session_label":
                trades["_event_key"] = pd.to_datetime(
                    trades["Time"], errors="coerce"
                ).dt.normalize()
            else:
                trades["_event_key"] = pd.to_datetime(
                    trades["Time"], errors="raise", utc=True
                )
            trades["_event_order"] = trades.groupby(
                "_event_key", dropna=False
            ).cumcount()
            merge_cols = [
                col
                for col in ["_event_key", "_event_order", "Asset", "Action", "Reason"]
                if col in trades.columns
            ]
            frame = frame.merge(
                trades[merge_cols].rename(
                    columns={
                        "Asset": "Display_asset",
                        "Action": "Display_action",
                        "Reason": "Display_reason",
                    }
                ),
                on=["_event_key", "_event_order"],
                how="left",
            )
        phases = frame.apply(cls._event_phase_from_row, axis=1)
        frame["Event_phase"] = phases
        if row_key_kind == "session_label":
            frame["Event_time_local"] = [
                cls._event_local_time_for_phase(phase) for phase in phases
            ]
            frame["Event_timestamp_local"] = [
                cls._event_timestamp_label(date_value, phase, timezone_label)
                for date_value, phase in zip(frame["_event_key"], phases)
            ]
        else:
            local_timestamps = [
                cls._exact_local_timestamp_label(value, timezone_label)
                for value in frame["Time"]
            ]
            frame["Event_timestamp_local"] = local_timestamps
            frame["Event_time_local"] = [
                value[11:19] if len(value) >= 19 else "" for value in local_timestamps
            ]
        frame["Event_timezone"] = timezone_label
        return frame.drop(columns=["_event_key", "_event_order"], errors="ignore")

    @staticmethod
    def _event_phase_from_row(row: pd.Series) -> str:
        reason = str(row.get("Display_reason") or row.get("Reason") or "").lower()
        action = str(row.get("Display_action") or row.get("Action") or "").lower()
        if "event close" in reason or action == "close_short":
            return "event_close"
        if "event open" in reason or action in {"exit", "new_short"}:
            return "event_open"
        if "session open" in reason or action == "buy":
            return "session_open"
        return ""

    @staticmethod
    def _event_local_time_for_phase(phase: str) -> str:
        if phase == "event_close":
            return "16:00"
        if phase in {"event_open", "session_open"}:
            return "09:30"
        return ""

    @classmethod
    def _event_timestamp_label(
        cls,
        date_value: Any,
        phase: str,
        timezone_label: str,
    ) -> str:
        timestamp = pd.to_datetime(date_value, errors="coerce")
        if pd.isna(timestamp):
            return ""
        local_time = cls._event_local_time_for_phase(phase)
        if not local_time:
            return timestamp.date().isoformat()
        suffix = (
            "ET"
            if str(timezone_label).strip() == "America/New_York"
            else str(timezone_label).strip()
        )
        return f"{timestamp.date().isoformat()} {local_time} {suffix}".strip()

    def _portfolio_asset_contribution_rows(
        self, equity_df: pd.DataFrame
    ) -> List[Dict[str, Any]]:
        contribution_cols = [
            str(col)
            for col in equity_df.columns
            if str(col).startswith("Contribution_")
        ]
        rows: List[Dict[str, Any]] = []
        for contribution_col in contribution_cols:
            asset = contribution_col.removeprefix("Contribution_")
            contribution = self._required_numeric_column(
                equity_df,
                contribution_col,
            )
            weight = self._required_numeric_column(equity_df, f"Weight_{asset}")
            rows.append(
                {
                    "asset": asset,
                    "return_contribution": self._finite_or_none(contribution.sum()),
                    "avg_weight": self._finite_or_none(weight.mean()),
                    "active_days": int((weight.abs() > 1e-12).sum()),
                }
            )
        rows.sort(
            key=lambda item: abs(
                self._required_record_number(item, "return_contribution")
            ),
            reverse=True,
        )
        return rows

    @staticmethod
    def _portfolio_universe_provenance(
        metadata: Dict[str, Any],
        data_quality: Dict[str, Any],
    ) -> Dict[str, Any]:
        candidates = [
            metadata.get("universe_provenance"),
            data_quality.get("universe_provenance")
            if isinstance(data_quality, dict)
            else None,
        ]
        validation = (
            metadata.get("run_validation", {})
            if isinstance(metadata.get("run_validation"), dict)
            else {}
        )
        candidates.append(validation.get("universe_provenance"))
        for candidate in candidates:
            if isinstance(candidate, dict) and candidate:
                return dict(candidate)

        config = (
            metadata.get("config", {})
            if isinstance(metadata.get("config"), dict)
            else {}
        )
        universe = (
            config.get("universe", {})
            if isinstance(config.get("universe"), dict)
            else {}
        )
        symbols = (
            universe.get("symbols", [])
            if isinstance(universe.get("symbols"), list)
            else []
        )
        source_ref = (
            universe.get("historical_constituents_path")
            or universe.get("universe_constituents_path")
            or universe.get("constituents_path")
            or universe.get("constituents_path")
            or universe.get("source_path")
            or universe.get("universe_path")
            or universe.get("source_ref")
            or universe.get("source")
        )
        return {
            "schema_version": "universe_provenance.v1",
            "source_type": "explicit_config_symbols" if symbols else "unknown",
            "source_ref": str(source_ref) if source_ref not in (None, "", []) else None,
            "policy": str(
                universe.get("universe_policy")
                or universe.get("survivorship_policy")
                or ""
            )
            or None,
            "as_of_date": str(universe.get("as_of_date") or universe.get("as_of") or "")
            or None,
            "configured_symbols": [str(item) for item in symbols],
            "runtime_symbols": [str(item) for item in symbols],
            "window_count": 0,
            "window_source_snapshots": [],
            "point_in_time_constituents": False,
            "constituents_validation": {
                "schema_version": "historical_universe_constituents_validation.v1",
                "status": "not_available",
                "path": str(source_ref) if source_ref not in (None, "", []) else None,
                "warnings": ["portfolio_metadata_missing_constituents_validation"],
                "errors": [],
            },
            "delisted_policy": str(universe.get("delisted_policy") or "") or None,
            "survivorship_bias_risk": "high" if symbols else "unknown",
            "provenance_status": "review",
            "warnings": ["legacy_metadata_missing_universe_provenance"],
        }

    @staticmethod
    def _truth_source_policy() -> Dict[str, Any]:
        return {
            "schema_version": "truth_source_policy.v1",
            "mode": "artifact_only",
            "source_refs_required": True,
            "silent_recompute_allowed": False,
            "warning_propagation": "required",
        }

    @staticmethod
    def _is_trade_style_portfolio(strategy_summary: Dict[str, Any]) -> bool:
        profile = str(strategy_summary.get("strategy_profile_id") or "").strip()
        preset = str(strategy_summary.get("strategy_preset_id") or "").strip()
        return (
            profile == "selection_timing_portfolio"
            or profile == "calendar_event_portfolio"
            or preset == "single_asset_signal"
        )

    @classmethod
    def _portfolio_strategy_table_label(
        cls,
        *,
        run_id: str,
        metadata: Dict[str, Any],
        config: Dict[str, Any],
        strategy_id: str,
        params: Dict[str, Any],
    ) -> str:
        asset_label = cls._portfolio_asset_label(metadata, config, strategy_id)
        display_rules = cls._strategy_rule_display_overrides(metadata, config)
        mode_label = display_rules.get(
            "mode_label"
        ) or cls._portfolio_strategy_identity_label(
            strategy_id, asset_label, params, config
        )
        param_parts = cls._semantic_combo_parts(params)
        parts = [
            part.strip()
            for part in [asset_label, mode_label, *param_parts]
            if isinstance(part, str) and part.strip()
        ]
        if not parts:
            return f"Strategy {str(run_id or strategy_id)[:8]}"
        deduped: List[str] = []
        seen: set[str] = set()
        for part in parts:
            key = part.lower()
            if key in seen:
                continue
            deduped.append(part)
            seen.add(key)
        return " | ".join(deduped)

    @classmethod
    def _portfolio_asset_label(
        cls,
        metadata: Dict[str, Any],
        config: Dict[str, Any],
        strategy_id: str,
    ) -> str:
        universe = (
            config.get("universe", {})
            if isinstance(config.get("universe"), dict)
            else {}
        )
        symbols = (
            universe.get("symbols", [])
            if isinstance(universe.get("symbols"), list)
            else []
        )
        clean_symbols = [
            str(symbol).strip().upper() for symbol in symbols if str(symbol).strip()
        ]
        if clean_symbols:
            return "-".join(clean_symbols)
        summary = (
            metadata.get("summary", {})
            if isinstance(metadata.get("summary"), dict)
            else {}
        )
        summary_symbols = (
            summary.get("symbols", [])
            if isinstance(summary.get("symbols"), list)
            else []
        )
        clean_summary_symbols = [
            str(symbol).strip().upper()
            for symbol in summary_symbols
            if str(symbol).strip()
        ]
        if clean_summary_symbols:
            return "-".join(clean_summary_symbols)
        known_symbols = {
            "agg",
            "btc",
            "dia",
            "dbc",
            "eem",
            "efa",
            "eth",
            "gld",
            "iau",
            "ief",
            "iwm",
            "qqq",
            "qqqm",
            "shy",
            "slv",
            "smh",
            "soxx",
            "spy",
            "sso",
            "tlt",
            "tmf",
            "ung",
            "upro",
            "usd",
            "usdt",
            "uso",
            "voo",
        }
        leading_symbols: List[str] = []
        for token in re.split(r"[^A-Za-z0-9]+", str(strategy_id or "")):
            clean = token.strip().lower()
            if clean in known_symbols:
                leading_symbols.append(clean.upper())
                continue
            break
        if leading_symbols:
            return "-".join(leading_symbols)
        first_token = str(strategy_id or "").split("_", 1)[0].strip()
        return first_token.upper() if first_token else "Portfolio"

    @classmethod
    def _portfolio_strategy_identity_label(
        cls,
        strategy_id: str,
        asset_label: str,
        params: Dict[str, Any],
        config: Dict[str, Any],
    ) -> str:
        tokens = [
            token
            for token in re.split(r"[^A-Za-z0-9]+", str(strategy_id or ""))
            if token
        ]
        filtered = cls._filtered_strategy_id_tokens(tokens, asset_label, params)
        if filtered:
            return cls._humanize_strategy_tokens(filtered)

        platform = (
            config.get("platform", {})
            if isinstance(config.get("platform"), dict)
            else {}
        )
        strategy_profile_id = str(
            platform.get("strategy_profile_id")
            or config.get("strategy_profile_id")
            or ""
        ).strip()
        strategy_preset_id = str(
            platform.get("strategy_preset_id") or config.get("strategy_preset_id") or ""
        ).strip()
        strategy_mode_id = str(
            platform.get("strategy_mode_id") or config.get("strategy_mode_id") or ""
        ).strip()
        identity_label = cls._render_strategy_identity_label_static(
            strategy_profile_id=strategy_profile_id,
            strategy_preset_id=strategy_preset_id,
            strategy_mode_id=strategy_mode_id,
        )
        if identity_label:
            return identity_label

        signals = (
            config.get("signals", {}) if isinstance(config.get("signals"), dict) else {}
        )
        entry = (
            signals.get("entry", {}) if isinstance(signals.get("entry"), dict) else {}
        )
        field_tokens = " ".join(
            str(entry.get(key, "")) for key in ("field", "right_field", "op")
        ).lower()
        if "ma" in field_tokens or "moving" in field_tokens:
            return "MA Cross"
        return "Portfolio Strategy"

    def _build_category_map(self, rows: List[Dict[str, Any]]) -> Dict[str, List[str]]:
        mapping: Dict[str, List[str]] = {}
        for category_id, config in CATEGORY_MAP.items():
            key = config["key"]
            sorted_rows = sorted(
                rows,
                key=lambda item: self._sort_value(
                    item.get(key),
                    ascending=bool(config["ascending"]),
                ),
                reverse=not bool(config["ascending"]),
            )
            mapping[category_id] = [
                str(item.get("backtest_id")) for item in sorted_rows[:20]
            ]
        return mapping

    def _infer_param_axes(self, rows: List[Dict[str, Any]]) -> List[str]:
        axis_counts: Dict[str, int] = {}
        for row in rows:
            combo = row.get("semantic_combo", {})
            if not isinstance(combo, dict):
                continue
            for key, value in combo.items():
                if value is None:
                    continue
                axis_counts[key] = axis_counts.get(key, 0) + 1
        ranked = sorted(axis_counts.items(), key=lambda item: (-item[1], item[0]))
        return [key for key, _count in ranked]

    @staticmethod
    def _render_parameter_domains(domains: Any) -> str:
        if not isinstance(domains, dict) or not domains:
            return "No tunable parameter domain recorded."
        rows: List[str] = []
        for name, spec in sorted(domains.items()):
            if not isinstance(spec, dict):
                rows.append(f"{name}: {spec}")
                continue
            if spec.get("type") == "range":
                rows.append(
                    f"{name}: {spec.get('start')} to {spec.get('end')} step {spec.get('step')}"
                )
            elif spec.get("type") == "set":
                values = spec.get("values", [])
                if isinstance(values, list):
                    rows.append(f"{name}: {', '.join(str(value) for value in values)}")
                else:
                    rows.append(f"{name}: {values}")
            else:
                rows.append(
                    f"{name}: {json.dumps(spec, ensure_ascii=False, sort_keys=True)}"
                )
        return "; ".join(rows)
