from __future__ import annotations

import copy
import hashlib
import json
import math
import threading
from collections import OrderedDict, defaultdict
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import pyarrow.parquet as pq

from app.api.metrics_contract_payload import METRICS_OVERVIEW_SCHEMA_VERSION
from app.runtime.result_package import ResultPackageError
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes
from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
from backtester.EngineRequest_backtester import validate_canonical_candidate_id
from app.api.matrix_presentation import normalize_matrix_metrics
from .payload_support import (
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
        reuse_research: bool = False,
        projection: str = "full",
    ) -> Dict[str, Any]:
        return self._build_parameter_matrix_payload(
            run_id,
            force=force,
            ranking_config_override=ranking_config_override,
            acceptance_config_override=acceptance_config_override,
            reuse_research=reuse_research,
            projection=projection,
        )

    def load_persisted_parameter_matrix_payload(self, run_id: str) -> Dict[str, Any]:
        """Read a saved heatmap, or the committed summary before projection exists."""

        path = self._chart_path(run_id, "parameter_heatmap_payload.json")
        if not path.is_file():
            _, summary = self._load_portfolio_matrix_summary(run_id)
            if not summary:
                raise FileNotFoundError(
                    f"persisted parameter matrix payload not found for run {run_id}"
                )
            return self._verified_matrix_metadata(run_id, summary)
        payload = self._load_json(path, {})
        if (
            not isinstance(payload, dict)
            or payload.get("schema_version") != PARAMETER_HEATMAP_SCHEMA_VERSION
        ):
            raise ValueError("persisted parameter matrix payload is stale or invalid")
        return self._verified_matrix_metadata(run_id, payload)

    def load_committed_candidate_index_metadata(self, run_id: str) -> Dict[str, Any]:
        """Read the canonical index without requiring a heatmap projection."""
        _, summary = self._load_portfolio_matrix_summary(run_id)
        if not summary:
            raise ResultPackageError("artifact_identity_mismatch", "committed candidate summary is missing")
        return self._verified_matrix_metadata(run_id, summary)["shared_artifact_metadata"]

    def _verified_matrix_metadata(
        self, run_id: str, payload: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Enrich only from one authenticated same-run canonical summary."""
        rows = payload.get("rows", [])
        if not isinstance(rows, list):
            raise ResultPackageError("artifact_identity_mismatch", "matrix rows must be a list")
        requires_index = any(
            isinstance(row, dict)
            and isinstance(row.get("candidate_detail_artifact"), dict)
            and row["candidate_detail_artifact"].get("index_schema")
            == "candidate_detail_index.v1"
            for row in rows
        )
        # The committed artifact set, not a possibly empty projection, decides
        # whether canonical matrix metadata and candidate binding are required.
        manifest = self.registry.load_artifact_manifest(
            run_id, artifact_types=frozenset({"portfolio_matrix_summary_json", "portfolio_metadata_json"}),
        )
        records = [
            item for item in manifest.get("artifacts", [])
            if item.get("artifact_type") == "portfolio_matrix_summary_json"
            or (
                item.get("artifact_type") == "portfolio_metadata_json"
                and any(name in Path(str(item.get("path") or "")).name.lower()
                        for name in ("portfolio_matrix_summary", "portfolio-matrix-summary"))
            )
        ]
        if not records and not requires_index and "shared_artifact_metadata" not in payload:
            # Non-shared runs have no canonical matrix summary to enrich from.
            return payload
        if len(records) != 1:
            raise ResultPackageError("artifact_identity_mismatch", "matrix metadata requires exactly one committed summary")
        path = self.registry.verified_artifact_path(run_id, records[0])
        # Parse the same bytes whose hash is checked, not a second unchecked read.
        raw = io_read_bytes(path)
        if "sha256:" + hashlib.sha256(raw).hexdigest() != records[0]["content_hash"]:
            raise ResultPackageError("artifact_hash", "matrix summary changed during read")
        try:
            summary = json.loads(raw)
        except (UnicodeError, json.JSONDecodeError) as exc:
            raise ResultPackageError("artifact_schema", "matrix summary JSON is invalid") from exc
        if (
            not isinstance(summary, dict)
            or summary.get("schema_version") != "portfolio_matrix_summary.v1"
            or summary.get("run_id") != run_id
            or payload.get("run_id") != run_id
            or not isinstance(summary.get("rows"), list)
        ):
            raise ResultPackageError("artifact_identity_mismatch", "matrix summary schema or run binding is invalid")
        canonical_path = self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "canonical_result_bundle.json"
        canonical = self._load_json(canonical_path, {})
        if canonical.get("artifact_type") == "cash_spot_bundle":
            self.registry.result_packages.verify_artifact_path(run_id, canonical_path)
            package = self.registry.result_packages.load_committed(run_id)
            committed = {row["candidate_id"] for row in package["candidates"]}
            native = {row["strategy_id"]: row for row in canonical.get("candidates", [])}
            source = {row["backtest_id"]: row for row in summary["rows"]}
            projected = {row["backtest_id"] for row in rows}
            counts = {key: summary.get(key) for key in ("domain_count", "selected_count", "executed_count")}
            no_domain = payload.get("availability") == "no_parameter_domain"
            if (canonical.get("validation", {}).get("status") != "valid"
                    or set(source) != committed or set(native) != committed
                    or len(source) != len(summary["rows"])
                    or counts["selected_count"] != len(source) or counts["executed_count"] != len(source)
                    or type(counts["domain_count"]) is not int or counts["domain_count"] < len(source)
                    or (not no_domain and projected != committed)
                    or (no_domain and (rows or payload.get("source_row_count") != len(source)))):
                raise ResultPackageError("artifact_identity_mismatch", "cash matrix committed candidate/count binding differs")
            for candidate, row in native.items():
                report = row.get("run_validation", {}).get("result_validation", {})
                if report.get("status") != "valid" or report.get("result_hash") not in canonical.get("result_hashes", []):
                    raise ResultPackageError("artifact_identity_mismatch", "cash matrix native validation binding differs")
            if payload.get("execution_counts") not in (None, counts):
                raise ResultPackageError("artifact_identity_mismatch", "cash matrix execution counts conflict")
            payload["execution_counts"] = counts
            payload["result_type"] = "cash_spot"
            return payload
        metadata = summary.get("shared_artifact_metadata")
        if (
            not isinstance(metadata, dict)
            or metadata.get("schema_version") != "shared_matrix_artifact_metadata.v2"
            or metadata.get("index_schema") != "candidate_detail_index.v1"
            or metadata.get("hash_algorithm") != "sha256"
            or not isinstance(metadata.get("storage_run_id"), str)
            or not metadata["storage_run_id"].strip()
        ):
            raise ResultPackageError("artifact_identity_mismatch", "matrix summary shared metadata is invalid")
        if "shared_artifact_metadata" in payload and payload["shared_artifact_metadata"] != metadata:
            raise ResultPackageError("artifact_identity_mismatch", "persisted matrix metadata conflicts with committed summary")
        def by_candidate(values):
            if not isinstance(values, list):
                raise ResultPackageError("artifact_identity_mismatch", "matrix summary candidate binding is invalid")
            result = {}
            for row in values:
                if not isinstance(row, dict):
                    raise ResultPackageError("artifact_identity_mismatch", "matrix summary candidate binding is invalid")
                try:
                    candidate = validate_canonical_candidate_id(row.get("backtest_id"))
                except ValueError as exc:
                    raise ResultPackageError("artifact_identity_mismatch", "matrix summary candidate binding is invalid") from exc
                if candidate in result:
                    raise ResultPackageError("artifact_identity_mismatch", "matrix summary duplicate candidate binding")
                result[candidate] = row
            return result
        canonical = by_candidate(summary["rows"])
        projected = by_candidate(rows)
        package = self.registry.result_packages.load_committed(run_id)
        committed = {row["candidate_id"] for row in package["candidates"]}
        no_domain = payload.get("availability") == "no_parameter_domain"
        if set(canonical) != committed or (
            not no_domain and set(projected) != committed
        ):
            raise ResultPackageError("artifact_identity_mismatch", "matrix summary candidate binding differs from committed package")
        canonical_axes = self._infer_param_axes(list(canonical.values())) if no_domain else []
        if no_domain and (
            len(canonical_axes) >= 2
            or (len(canonical_axes) == 1 and len(canonical) > 1)
            or rows != []
            or type(payload.get("source_row_count")) is not int
            or payload["source_row_count"] != len(canonical)
        ):
            raise ResultPackageError("artifact_identity_mismatch", "no-domain summary source count or empty-row contract is invalid")
        if metadata.get("candidate_count") != len(canonical):
            raise ResultPackageError("artifact_identity_mismatch", "matrix summary metadata candidate count is invalid")
        for candidate, row in projected.items():
            source = canonical[candidate]
            for field in ("candidate_detail_artifact", "candidate_detail_locator", "detail_available", "result_materialization"):
                if (field in row) != (field in source) or row.get(field) != source.get(field):
                    raise ResultPackageError("artifact_identity_mismatch", "matrix summary descriptor or locator binding conflicts")
        for candidate, source in canonical.items():
            descriptor = source.get("candidate_detail_artifact")
            if (
                not isinstance(descriptor, dict)
                or descriptor.get("schema_version") != "candidate_artifact_descriptor.v1"
                or descriptor.get("contract_id") != "lo2cin4bt.candidate_detail_artifact.v1"
                or descriptor.get("artifact_type") != "backtest_candidate_detail"
                or descriptor.get("run_id") != run_id
                or descriptor.get("storage_run_id") != metadata["storage_run_id"]
                or descriptor.get("candidate_id") != candidate
                or descriptor.get("index_schema") != "candidate_detail_index.v1"
                or descriptor.get("index_ref") != {
                    "candidate_id": candidate,
                    "candidate_index": descriptor.get("candidate_index"),
                }
            ):
                raise ResultPackageError("artifact_identity_mismatch", "matrix summary descriptor binding is invalid")
        for candidate, source in canonical.items():
            if source.get("detail_available") is False:
                if source.get("result_materialization") != "summary_only":
                    raise ResultPackageError("artifact_identity_mismatch", "no-detail candidate is not Summary")
                paths = self.registry.resolve_run_paths(run_id)
                indexed = load_candidate_detail_index(metadata,
                    managed_root=paths["snapshot_dir"] / "managed_artifacts", candidate_id=candidate)
                if indexed.get("detail_available") is not False or candidate not in indexed.get("summary_refs", {}):
                    raise ResultPackageError("artifact_identity_mismatch", "Summary row lacks verified no-detail index")
        enriched = copy.deepcopy(payload)
        enriched["shared_artifact_metadata"] = copy.deepcopy(metadata)
        return enriched

    def _build_parameter_matrix_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
        ranking_config_override: Optional[Dict[str, Any]] = None,
        acceptance_config_override: Optional[Dict[str, Any]] = None,
        reuse_research: bool = False,
        projection: str = "full",
    ) -> Dict[str, Any]:
        path = self._chart_path(run_id, "parameter_heatmap_payload.json")
        if (
            path.exists()
            and not force and projection == "full"
            and ranking_config_override is None
            and acceptance_config_override is None
        ):
            cached_payload = self._load_json(path, {})
            from validation_workflow.RobustSelector_validation_workflow import CLUSTERING_METHOD_VERSION
            if (
                isinstance(cached_payload, dict)
                and cached_payload.get("schema_version")
                == PARAMETER_HEATMAP_SCHEMA_VERSION
                and (cached_payload.get("result_type") not in {"cash_spot", "usdt_perpetual"}
                     or cached_payload.get("research_projection_version") == "saved_candidate_research.v1")
                and (not cached_payload.get("research_projection_version") and not cached_payload.get("research_basis") and not cached_payload.get("cluster_summary")
                     or cached_payload.get("research_basis", {}).get("clustering_method_version") == CLUSTERING_METHOD_VERSION)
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
            overview = MetricsContractPayloadService(self.registry).load(run_id)
        except (FileNotFoundError, ValueError):
            if not has_portfolio_matrix_rows:
                raise
            assert matrix_summary_path is not None
            overview_path = matrix_summary_path
            overview = {
                "schema_version": METRICS_OVERVIEW_SCHEMA_VERSION,
                "artifact_type": "multi_asset_portfolio_matrix_bundle",
                "result_type": "cash_spot" if all(row.get("result_type") == "cash_spot" for row in matrix_summary.get("rows", [])) else ("usdt_perpetual" if all(row.get("result_type") == "usdt_perpetual" for row in matrix_summary.get("rows", [])) else "portfolio"),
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
                reuse_research=reuse_research,
                projection=projection,
                strategy_summary=strategy_summary,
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
            payload_row.setdefault("rank", rank)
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
        reuse_research: bool = False,
        strategy_summary: Optional[Dict[str, Any]] = None,
        projection: str = "full",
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
        rows = normalize_matrix_metrics({"rows": rows})["rows"]
        if overview.get("result_type") == "portfolio" and matrix_summary.get("shared_artifact_metadata"):
            verified = self._verified_matrix_metadata(run_id, {"run_id": run_id, "rows": rows})
            portfolio_metrics = self.saved_portfolio_candidate_metrics(run_id, verified, overview)
            rows = [{**row, **portfolio_metrics.get(row["backtest_id"], {})} for row in rows]
        def saved_sharpe_order(item):
            value = item.get("sharpe")
            valid = type(value) in (int, float) and math.isfinite(value)
            return (not valid, -value if valid else 0, str(item.get("backtest_id") or ""))
        sorted_rows = sorted(rows, key=saved_sharpe_order)
        for rank, row in enumerate(sorted_rows, start=1):
            combo = row.get("semantic_combo", {}) if isinstance(row, dict) else {}
            payload_row = dict(row)
            payload_row.setdefault("rank", rank)
            payload_row["semantic_combo"] = combo if isinstance(combo, dict) else {}
            payload_row["strategy_display_label"] = row.get("label")
            matrix_rows.append(payload_row)
        def with_shared_metadata(payload):
            if isinstance(matrix_summary, dict):
                payload["execution_counts"] = {key: matrix_summary[key] for key in ("domain_count", "selected_count", "executed_count") if key in matrix_summary}
            if matrix_summary_path is not None and "shared_artifact_metadata" in matrix_summary:
                payload["shared_artifact_metadata"] = copy.deepcopy(
                    matrix_summary["shared_artifact_metadata"]
                )
            return payload

        param_axes = self._infer_param_axes(matrix_rows)
        authority_identity = None
        cash_reader = getattr(self, "cash_trade_summary_reader", None)
        if (reuse_research or cash_reader is not None) and overview.get("result_type") == "cash_spot" and matrix_summary_path is not None:
            record = self.registry.result_packages.verify_artifact_path(run_id, matrix_summary_path)
            raw = io_read_bytes(matrix_summary_path)
            if "sha256:" + hashlib.sha256(raw).hexdigest() != record["content_hash"] or json.loads(raw) != matrix_summary:
                raise ResultPackageError("artifact_hash", "matrix summary changed during read")
            self._verified_matrix_metadata(run_id, {"run_id": run_id, "rows": rows})
            canonical_path = self.registry.resolve_run_paths(run_id)["snapshot_dir"] / "canonical_result_bundle.json"
            canonical_record = self.registry.result_packages.verify_artifact_path(run_id, canonical_path)
            authority_identity = {"summary": record["content_hash"], "canonical": canonical_record["content_hash"]}
            if cash_reader is not None and projection != "basic":
                canonical_raw = io_read_bytes(canonical_path)
                if "sha256:" + hashlib.sha256(canonical_raw).hexdigest() != canonical_record["content_hash"]:
                    raise ResultPackageError("artifact_hash", "cash canonical changed during read")
                canonical = json.loads(canonical_raw)
                natives = canonical.get("candidates", [])
                by_id = {item["strategy_id"]: item for item in natives}
                if len(by_id) != len(natives):
                    raise ResultPackageError("artifact_identity_mismatch", "duplicate native candidate")
                matrix_rows = self._join_verified_cash_trade_metrics(run_id, matrix_rows, by_id, cash_reader)
        if overview.get("result_type") in {"cash_spot", "usdt_perpetual"}:
            payload = self._build_native_parameter_matrix_payload(
                run_id=run_id, rows=matrix_rows, param_axes=param_axes,
                overview_path=source_path, result_type=str(overview["result_type"]),
                artifact_type=str(overview.get("artifact_type") or "native_account_bundle"),
                ranking_config=ranking_config_override, acceptance_config=acceptance_config_override,
                reuse_research=reuse_research and overview.get("result_type") == "cash_spot" and matrix_summary_path is not None,
                strategy_summary=strategy_summary, authority_identity=authority_identity,
                basic=projection == "basic" and overview.get("result_type") == "cash_spot")
            if authority_identity is not None:
                payload["projection_authority"] = authority_identity
            if projection == "basic" and overview.get("result_type") == "cash_spot":
                payload["pre_review_acceptance_config"] = copy.deepcopy(acceptance_config_override or {})
                payload["ranking_config"] = copy.deepcopy(ranking_config_override or {})
            payload["study_summary"]["mode"] = "selected_native_summary"
            return with_shared_metadata(payload)

        if len(param_axes) < 2:
            if len(param_axes) == 1 and len(matrix_rows) > 1:
                return with_shared_metadata(self._build_native_parameter_matrix_payload(
                    run_id=run_id,
                    rows=matrix_rows,
                    param_axes=param_axes,
                    overview_path=source_path,
                    result_type=str(overview.get("result_type") or "portfolio"),
                    artifact_type=str(
                        overview.get("artifact_type", "multi_asset_portfolio_backtest")
                    ),
                ))
            return with_shared_metadata(self._build_no_parameter_matrix_payload(
                run_id=run_id,
                overview=overview,
                overview_path=overview_path,
                reason=(
                    "No varied portfolio parameter domain is available for this run. "
                    "Fixed portfolios and single-policy portfolio runs should be reviewed in Backtests."
                ),
                result_type=str(overview.get("result_type") or "portfolio"),
                artifact_type=str(
                    overview.get("artifact_type", "multi_asset_portfolio_backtest")
                ),
            ))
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
            for field in ("candidate_detail_artifact", "candidate_detail_locator", "detail_available", "result_materialization", "trade_outcome_basis"):
                if field in source_row:
                    payload_row[field] = source_row[field]
        payload = with_shared_metadata(payload)
        payload["result_type"] = str(overview.get("result_type") or "portfolio")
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
        return with_shared_metadata(payload)

    def saved_portfolio_candidate_metrics(
        self, run_id: str, matrix: Dict[str, Any], overview: Dict[str, Any],
        *, candidate_id: str | None = None,
    ) -> Dict[str, Dict[str, Any]]:
        """Read existing candidate metrics and verified rebalance NAV, without projecting details."""
        metadata = matrix.get("shared_artifact_metadata")
        if overview.get("result_type") != "portfolio" or not isinstance(metadata, dict):
            return {}
        source = {row["backtest_id"]: row for row in matrix["rows"]
                  if row.get("result_type") == "portfolio" and row.get("detail_available") is not False}
        if candidate_id is not None:
            source = {candidate_id: source[candidate_id]} if candidate_id in source else {}
        if not source:
            return {}
        package = self.registry.result_packages
        package.verify_artifact_path(run_id, Path(metadata["index_path"]))
        indexed = load_candidate_detail_index(
            metadata, managed_root=self._snapshot_path(run_id, "managed_artifacts"),
            candidate_id=candidate_id,
        )
        by_file: dict[str, dict[str, int]] = defaultdict(dict)
        for candidate in source:
            audit = indexed["tables_by_candidate"].get(candidate, {}).get("rebalance_audit")
            if audit is None:
                raise ResultPackageError("artifact_identity_mismatch", "portfolio candidate audit is missing")
            by_file[audit["path"]][candidate] = audit["row_count"]
        canonical = {row["backtest_id"]: row for row in overview.get("rows", [])}
        metrics = {}
        for path, expected in by_file.items():
            package.verify_artifact_path(run_id, Path(path))
            audits: dict[str, list[tuple[object, float | None]]] = defaultdict(list)
            table = pq.ParquetFile(io_path(path))
            if set(("Backtest_id", "Time", "Equity_value")).issubset(table.schema_arrow.names):
                for batch in table.iter_batches(columns=["Backtest_id", "Time", "Equity_value"]):
                    for row in batch.to_pylist():
                        key = row["Backtest_id"]
                        if key in expected:
                            audits[key].append((row["Time"], row["Equity_value"]))
            elif any(expected.values()):
                raise ResultPackageError("artifact_schema", "portfolio audit is missing NAV or time")
            for candidate, count in expected.items():
                records = audits[candidate]
                if len(records) != count:
                    raise ResultPackageError("artifact_identity_mismatch", "portfolio audit row count differs")
                values = [
                    (end / start) - 1.0
                    for (start_time, start), (end_time, end) in zip(records, records[1:])
                    if start_time and end_time and start is not None and start != 0 and end is not None
                ]
                wins = [value for value in values if value > 0.0]
                losses = [value for value in values if value < 0.0]
                row = canonical.get(candidate, {})
                metrics[candidate] = {
                    "sortino": row.get("sortino"),
                    "calmar": row.get("calmar"),
                    "win_rate": len(wins) / len(values) if values else None,
                    "profit_factor": sum(wins) / -sum(losses) if losses else None,
                    "trade_count": len(values),
                    "rebalance_count": source[candidate].get("rebalance_count"),
                    "trade_outcome_basis": "portfolio_value_intervals",
                }
        return metrics

    def _join_verified_cash_trade_metrics(self, run_id, rows, natives, reader):
        """Join already-verified native trade reports before research classification."""
        joined = []
        for row in rows:
            candidate = row.get("backtest_id")
            native = natives.get(candidate)
            if not native or native.get("strategy_id") != candidate:
                raise ResultPackageError("artifact_identity_mismatch", "cash trade candidate differs")
            if row.get("detail_available") is False or row.get("result_materialization") == "summary_only":
                joined.append(dict(row))
                continue
            report = reader(run_id, candidate)
            expected = {"run_id": run_id, "candidate_id": candidate,
                "native_result_hash": native.get("run_validation", {}).get("result_validation", {}).get("result_hash"),
                **{key: native.get(key) for key in ("request_hash", "source_bundle_id", "source_content_hash")}}
            if any(not value or report.get(key) != value for key, value in expected.items()):
                raise ResultPackageError("artifact_identity_mismatch", "cash trade report identity differs")
            if row.get("Native_result_hash") not in (None, expected["native_result_hash"]):
                raise ResultPackageError("artifact_identity_mismatch", "cash matrix native result differs")
            result = dict(row)
            trade = report.get("trade") or {}
            result["cash_trade_summary_context"] = {**expected, "available": trade.get("available") is True,
                "source_hashes": (report.get("source_hashes") or {}).get("trade", [])}
            if trade.get("available") is True:
                stats, metrics = trade.get("statistics") or {}, trade.get("cycle_metrics") or {}
                count, factor = stats.get("completed_count"), stats.get("profit_factor")
                win = metrics.get("completed_cycle_win_fraction") or {}
                fraction, winning = win.get("value"), win.get("winning_count")
                if (type(count) is not int or count < 0 or metrics.get("sample_count") != count
                    or metrics.get("population") != "all_completed_native_cycles_excluding_open_cycles"
                    or win.get("unit") != "fraction" or win.get("denominator") != count
                    or type(winning) is not int or not 0 <= winning <= count
                    or (fraction is None and not isinstance(win.get("reason"), str))
                    or (fraction is not None and (type(fraction) not in (int, float) or not math.isfinite(fraction) or not 0 <= fraction <= 1 or win.get("reason") is not None))
                    or (factor is None and not isinstance(stats.get("profit_factor_reason"), str))
                    or (factor is not None and (type(factor) not in (int, float) or not math.isfinite(factor) or factor < 0))
                    or (count == 0 and (fraction is not None or factor is not None))):
                    raise ResultPackageError("artifact_identity_mismatch", "cash trade report population invalid")
                for key, alias, value in (("trade_count", "Trade_count", count), ("win_rate", "Win_rate", fraction), ("profit_factor", "Profit_factor", factor)):
                    for field in (key, alias):
                        existing = result.get(field)
                        if existing is not None and existing != value:
                            raise ResultPackageError("artifact_identity_mismatch", "cash trade metric conflicts with saved row")
                        result[field] = value
            joined.append(result)
        return joined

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

    def _build_native_parameter_matrix_payload(
        self,
        *,
        run_id: str,
        rows: List[Dict[str, Any]],
        param_axes: List[str],
        overview_path: Path,
        result_type: str,
        artifact_type: str,
        ranking_config: Optional[Dict[str, Any]] = None,
        acceptance_config: Optional[Dict[str, Any]] = None,
        reuse_research: bool = False,
        strategy_summary: Optional[Dict[str, Any]] = None,
        authority_identity: Optional[Dict[str, Any]] = None,
        basic: bool = False,
    ) -> Dict[str, Any]:
        axis_values = {}
        for axis in param_axes:
            observed = {}
            for row in rows:
                params = row.get("params") or row.get("semantic_combo") or {}
                value = params.get(axis)
                if isinstance(value, (str, bool, int, float)) and (not isinstance(value, float) or math.isfinite(value)):
                    observed[json.dumps(value, sort_keys=True)] = value
            axis_values[axis] = sorted(observed.values(), key=lambda value: (0, value) if type(value) in (int, float) else (1, str(value)))
        varied_axes = [axis for axis in param_axes if len(axis_values[axis]) > 1]
        heatmap = len(varied_axes) >= 2
        objectives = [key for key in ("sharpe", "sortino", "calmar", "total_return", "cagr", "max_drawdown")
            if any(type(row.get(key)) in (int, float) and math.isfinite(row[key]) for row in rows)]
        payload = {
            "schema_version": PARAMETER_HEATMAP_SCHEMA_VERSION,
            "contract_id": "lo2cin4bt-app-parameter-heatmap-payload-v2",
            "run_id": run_id,
            "availability": "available" if heatmap else "table_only_single_axis",
            "reason": "Saved candidate metrics projected over observed parameter values." if heatmap else "Fewer than two observed parameter axes vary; retained candidates are shown as a table.",
            "result_type": result_type,
            "artifact_type": artifact_type,
            "rows": rows,
            "source_row_count": len(rows),
            "shortlist_rows": rows[: min(20, len(rows))],
            "cluster_summary": [],
            "parameter_importance": [],
            "study_summary": {
                "sampler": "post_run_review",
                "mode": "selected_native_summary" if heatmap else "single_axis_parameter_review",
                "objective": "sharpe",
                "n_trials": len(rows),
                "n_startup_trials": 0,
                "completed_trials": len(rows),
                "pruned_trials": 0,
                "best_robust_score": None,
                "accepted_candidate_count": len(rows),
                "cluster_count": 0,
                "warnings": (["single_axis_table_only"] if not heatmap else []) + ["study_summary_derived_from_existing_results"],
            },
            "objectives": objectives,
            "param_axes": param_axes,
            "default_x_axis": (varied_axes or param_axes or [""])[0],
            "default_y_axis": varied_axes[1] if heatmap else "",
            "aggregation_modes": ["mean", "median", "best", "worst"] if heatmap else ["ranked_table"],
            "reduction_modes": ["fixed"] if heatmap else [],
            "axis_values": axis_values,
            "search_source_options": [{"id": "all_existing_results", "label": "All completed results"}] if heatmap else [],
            "default_search_source": "all_existing_results",
            "ml_search_status": "not_applicable",
            "selected_representative_mode": "fixed" if heatmap else "ranked_table",
            "future_live_search_config": {
                "label": "Saved parameter review",
                "source_filename": "portfolio metrics artifacts",
                "mode": "post_run_review",
                "note": "Observed saved candidates only; no new robustness or plateau calculation.",
            },
            "artifact_source_refs": [str(overview_path)],
            "generated_at": self._now_iso(),
        }

        if basic:
            payload["projection_readiness"] = {"trade_summary": "pending", "research": "pending"}
            payload["study_summary"]["accepted_candidate_count"] = None
            payload["study_summary"]["cluster_count"] = None
            payload["shortlist_rows"] = []
            for row in payload["rows"]:
                for key in ("profit_factor", "win_rate", "trade_count", "Profit_factor", "Win_rate", "Trade_count", "Avg_trade_return", "cash_trade_summary_context", "pre_review_status", "acceptance", "acceptance_basis", "acceptance_reason", "robust_score", "local_plateau_score"):
                    row.pop(key, None)
            return payload
        payload["research_projection_version"] = "saved_candidate_research.v1"
        if len(rows) > 1 and param_axes:
            builder = getattr(self, "heatmap_builder", None)
            if builder is None:
                from validation_workflow.HeatmapMatrixBuilder_validation_workflow import HeatmapMatrixBuilder
                builder = HeatmapMatrixBuilder()
            research = None
            key = None
            if reuse_research:
                from validation_workflow.RobustSelector_validation_workflow import CLUSTERING_METHOD_VERSION
                try:
                    identity = json.dumps({"root": str(self.repo_root), "run_id": run_id, "rows": rows,
                        "axes": param_axes, "ranking": builder._resolve_ranking_config(ranking_config),
                        "acceptance": builder._resolve_pre_review_acceptance_config(acceptance_config),
                        "strategy_summary": strategy_summary, "authority": authority_identity,
                        "method": CLUSTERING_METHOD_VERSION},
                        sort_keys=True, separators=(",", ":"), allow_nan=False)
                    key = hashlib.sha256(identity.encode("utf-8")).hexdigest()
                except (TypeError, ValueError):
                    key = None
                lock = self.__dict__.setdefault("_research_cache_lock", threading.RLock())
                with lock:
                    cache = self.__dict__.setdefault("_research_cache", OrderedDict())
                    if key is not None and key in cache:
                        cache.move_to_end(key)
                        research = json.loads(cache[key])
            if research is None:
                research = builder.build_payload(run_id=run_id, rows=rows, param_axes=param_axes,
                                                 ranking_config=ranking_config, acceptance_config=acceptance_config)
                if reuse_research and key is not None:
                    try:
                        encoded = json.dumps(research, separators=(",", ":"), allow_nan=False).encode("utf-8")
                    except (TypeError, ValueError):
                        encoded = b""
                    if encoded and len(encoded) <= 8 * 1024 * 1024:
                        with lock:
                            cache[key] = encoded
                            cache.move_to_end(key)
                            while len(cache) > 8 or sum(map(len, cache.values())) > 8 * 1024 * 1024:
                                cache.popitem(last=False)
            derived_by_id = {str(row["backtest_id"]): row for row in research["rows"]}
            payload["rows"] = []
            for original in rows:
                merged = copy.deepcopy(original)
                derived = derived_by_id[str(original["backtest_id"])]
                merged["research_rank"] = derived.get("rank")
                for key in ("local_plateau_score", "robust_score", "stability_score", "scoring_status",
                            "acceptance", "acceptance_reason", "metric_basis", "pre_review_status", "acceptance_basis"):
                    if key in derived:
                        merged[key] = derived[key]
                payload["rows"].append(merged)
            for key in ("parameter_importance", "cluster_summary", "plateau_summary", "shortlist_rows",
                        "research_basis", "ranking_config", "pre_review_acceptance_config",
                        "wfa_pack_previews", "wfa_pack_strategies", "default_wfa_pack_strategy"):
                payload[key] = research[key]
            source_rows = {str(row.get("backtest_id")): row for row in rows}
            for item in payload["shortlist_rows"]:
                source = source_rows.get(str(item.get("backtest_id")), {})
                if "cash_trade_summary_context" in source:
                    item["cash_trade_summary_context"] = copy.deepcopy(source["cash_trade_summary_context"])
            payload["search_source_options"].append({"id": "accepted_candidates", "label": "符合回測內條件"})
            payload["study_summary"].update(
                best_robust_score=research["study_summary"]["best_robust_score"],
                accepted_candidate_count=0, cluster_count=len(payload["cluster_summary"]))
            for key in ("robust_score", "local_plateau_score"):
                if any(type(row.get(key)) in (int, float) and math.isfinite(row[key]) for row in payload["rows"]):
                    payload["objectives"].append(key)
            payload["future_live_search_config"]["note"] = "Descriptive in-sample research over saved candidates only; no optimizer or independent validation executed."
        return payload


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
