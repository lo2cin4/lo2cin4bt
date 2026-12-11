"""Unified WFA runner for portfolio-accounting strategies.

This runner is deliberately backend-only.  It executes the selected-optimum WFA
contract against the unified Rust EngineRequest service:

1. enumerate candidate policies from strategy parameter domains;
2. run every candidate inside the IS/train window;
3. select rank 1 by objective;
4. run only that selected policy on the paired OOS/test window.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass
import copy
import json
import logging
import math
import numbers
import os
import time
from pathlib import Path
from typing import Any, Dict, List, Optional, cast

import numpy as np
import pandas as pd

from backtester.EngineRequest_backtester import (
    build_engine_request,
    canonical_candidate_id,
    canonical_parameter_suffix,
    strategy_run_from_engine_request,
    validate_base_strategy_id,
    validate_canonical_candidate_id,
)
from backtester.ExecutionCapabilityPreflight_backtester import (
    preflight_execution_capability,
)
from backtester.EvaluationInterval_backtester import (
    _required_reference_ids,
    resolve_evaluation_interval,
)
from backtester.StrategyRunConfig_backtester import (
    expand_parameter_combinations,
    normalize_strategy_run_config,
)
from backtester.UnifiedBacktestRunner_backtester import (
    UnifiedBacktestRunnerBacktester,
    _supports_rust_effective_context_route,
    _requested_asof_feature_ids,
)
from dataloader.market_data_bundle import MarketDataBundleV3
from utils.filename_utils import artifact_run_id_from_canonical_id
from metricstracker.MetricConfig_metricstracker import resolve_metric_config
from validation_workflow.WFAEffectiveContext_validation_workflow import (
    WFAEffectiveContextUnsupportedError,
    WFAFoldEffectiveContextValidation,
    validate_wfa_fold_effective_contexts,
)


@dataclass
class UnifiedPortfolioWFAResult:
    selected_optimum: pd.DataFrame
    candidate_diagnostics: pd.DataFrame
    window_backtests: List[Dict[str, Any]]
    metadata: Dict[str, Any]


class _NoSelectionOutcome(Exception):
    def __init__(self, reason, rankable_count=0):
        self.reason = reason
        self.rankable_count = rankable_count
        super().__init__(reason)


def _wfa_chunk_progress_callback(callback, *, window_id, chunk_index, offset, candidate_total):
    if callback is None:
        return None
    def forward(event):
        native = dict(event)
        completed = native.get("candidate_completed")
        native["wfa_context"] = {
            "window_id": window_id, "chunk_index": chunk_index, "chunk_offset": offset,
            "window_candidate_completed": offset + completed if type(completed) is int and 0 <= completed <= candidate_total - offset else None,
            "window_candidate_total": candidate_total,
        }
        callback(native)
    return forward


class UnifiedPortfolioWFARunner:
    """Run walk-forward optimization using the unified portfolio engine."""

    def __init__(
        self,
        *,
        market_data_bundle: MarketDataBundleV3,
        strategy_config: Dict[str, Any],
        wfa_config: Optional[Dict[str, Any]] = None,
        artifact_output_dir: Optional[Path] = None,
        oos_artifact_owner_resolver=None,
        bound_source_context: Optional[Dict[str, Any]] = None,
        source_context: Optional[Dict[str, Any]] = None,
        progress_callback=None,
    ) -> None:
        from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
        validate_unified_wfa_config(wfa_config or {})
        if not isinstance(market_data_bundle, MarketDataBundleV3):
            raise TypeError(
                "UnifiedPortfolioWFARunner requires a sealed MarketDataBundleV3"
            )
        self.strategy_config = normalize_strategy_run_config(
            copy.deepcopy(strategy_config or {})
        )
        self.oos_artifact_owner_resolver = oos_artifact_owner_resolver
        self.progress_callback = progress_callback
        data_request = build_engine_request(
            self.strategy_config,
            request_id="validation_workflow:market_data",
            run_scope="single",
        )
        self.bound_source_context = self._validated_bound_source_context(
            market_data_bundle, bound_source_context, data_request
        )
        if self.bound_source_context is not None:
            data_request = copy.deepcopy(self.bound_source_context["engine_request"])
        else:
            market_data_bundle.validate_against_engine_request(data_request)
        self.market_data_bundle = market_data_bundle
        self.execution_timeline = market_data_bundle.load_execution_timeline()
        capability = (data_request.get("simulation") or {}).get("cash_quantity_capability") or {}
        if capability.get("schema_version") == "cash_quantity_execution.v5":
            # Stock-margin WFA uses this frame only to plan window indices.
            # The native cash route consumes the complete sealed bundle, including
            # each symbol's available history, not these control values.
            self.market_data = {"timeline": self.execution_timeline[["session_label"]].copy()}
        else:
            self.market_data = market_data_bundle.load_frames()
        close = self._control_frame(self.market_data)
        if not isinstance(close, pd.DataFrame) or close.empty:
            raise ValueError("UnifiedPortfolioWFARunner requires non-empty close data")
        self.execution_timeline = self.execution_timeline.reindex(close.index)
        if self.execution_timeline.isna().any().any():
            raise ValueError(
                "WFA close data does not align with the typed execution timeline"
            )
        self._ordered_session_labels = self._validated_ordered_session_labels(
            self.execution_timeline["session_label"]
        )
        requirements = data_request.get("data_requirements") or {}
        reference_labels: Dict[str, List[str]] = {}
        for feature_id in _required_reference_ids(requirements):
            rows = market_data_bundle.load_reference_rows(feature_id)
            if "source_session_label" in rows.columns:
                reference_labels[feature_id] = rows["source_session_label"].astype(str).tolist()
        interval_request = data_request
        request_requirements = data_request.get("data_requirements")
        request_workflow = data_request.get("workflow")
        request_window = (
            request_workflow.get("window")
            if isinstance(request_workflow, dict)
            and isinstance(request_workflow.get("window"), dict)
            else {}
        )
        if (
            isinstance(request_requirements, dict)
            and "perpetual_execution_spec" not in data_request.get("simulation", {})
            and not request_requirements.get("request_coverage")
            and self.bound_source_context is None
            and not request_window.get("start")
            and not request_window.get("end")
        ):
            interval_request = copy.deepcopy(data_request)
            interval_request["data_requirements"]["start_date"] = None
            interval_request["data_requirements"]["end_date"] = None
        self._evaluation_interval_metadata = resolve_evaluation_interval(
            engine_request=interval_request,
            manifest=market_data_bundle.read_manifest(),
            execution_session_labels=self._ordered_session_labels,
            reference_session_labels=reference_labels,
        )
        effective_start = self._evaluation_interval_metadata["effective_start"]
        effective_end = self._evaluation_interval_metadata["effective_end"]
        self._evaluation_session_labels = [
            label
            for label in self._ordered_session_labels
            if effective_start <= label <= effective_end
        ]
        self.wfa_config = copy.deepcopy(wfa_config or {})
        self.artifact_output_dir = (
            Path(artifact_output_dir).resolve()
            if artifact_output_dir is not None
            else None
        )
        if self.artifact_output_dir is not None:
            self.artifact_output_dir.mkdir(parents=True, exist_ok=True)
        self._candidate_artifact_indexes: List[str] = []
        self._native_train_batches: List[Dict[str, Any]] = []
        self._cash_train_batches: List[Dict[str, Any]] = []
        self.source_context = copy.deepcopy(source_context or {})
        self.metric_config = resolve_metric_config(
            self.strategy_config.get("metricstracker")
            if isinstance(self.strategy_config.get("metricstracker"), dict)
            else {},
            source_config=self.strategy_config,
        )
        strategy_platform = self.strategy_config.get("platform")
        strategy_workflow = (
            strategy_platform.get("workflow_id")
            if isinstance(strategy_platform, dict)
            else None
        )
        self.workflow_id = str(
            self.wfa_config.get("workflow_id") or strategy_workflow or ""
        ).strip()
        if self.workflow_id not in {"walk_forward_analysis", "rolling_validation"}:
            raise ValueError(
                "UnifiedPortfolioWFARunner requires workflow_id="
                "walk_forward_analysis or rolling_validation"
            )
        self.objectives = self._objectives()
        self.selection_constraints = self._resolve_selection_constraints()
        self._last_windowing_metadata: Dict[str, Any] = {}
        self._metrics_annualization: Dict[str, Any] = {}
        self._warmup_projection_evidence: List[Dict[str, Any]] = []
        self._derived_bar_cache_evidence: List[Dict[str, Any]] = []

    @staticmethod
    def _validated_bound_source_context(bundle, context, expected_request):
        from backtester.StockPriceBasisConfig_backtester import (
            AUTHORING_VERSIONS, BOUND_VERSIONS, bind_request_source,
        )
        from backtester.EngineRequest_backtester import validate_engine_request
        expected_capability = (expected_request.get("simulation") or {}).get("cash_quantity_capability") or {}
        expected_policy = expected_capability.get("stock_price_basis_policy") or {}
        if expected_policy.get("schema_version") not in AUTHORING_VERSIONS | BOUND_VERSIONS:
            return None
        if not isinstance(context, dict) or not isinstance(context.get("engine_request"), dict):
            raise ValueError("stock source context missing")
        if context.get("bundle_id") != bundle.bundle_id or context.get("content_hash") != bundle.content_hash:
            raise ValueError("stock source bundle identity differs")
        verified = copy.deepcopy(context)
        request = verified["engine_request"]
        if request.get("data_requirements") != expected_request.get("data_requirements"):
            raise ValueError("stock source requirements differ")
        policy = ((request.get("simulation") or {}).get("cash_quantity_capability") or {}).get("stock_price_basis_policy") or {}
        if policy.get("schema_version") not in BOUND_VERSIONS:
            raise ValueError("stock source binding missing")
        validate_engine_request(request)
        bundle.validate_against_engine_request(request)
        bind_request_source(request, None, bundle.manifest_path)
        bind_request_source(copy.deepcopy(expected_request), copy.deepcopy(policy), bundle.manifest_path)
        return verified

    def run(self) -> UnifiedPortfolioWFAResult:
        windows = self._windows()
        all_candidates = self._candidate_configs()
        candidates = all_candidates
        budget_metadata = self._candidate_budget_metadata(all_candidates, candidates)
        workflow = self.workflow_id
        selected_rows: List[Dict[str, Any]] = []
        diagnostic_rows: List[Dict[str, Any]] = []
        window_backtests: List[Dict[str, Any]] = []
        train_backend_counts: Dict[str, int] = {}
        selection_outcomes: List[Dict[str, Any]] = []
        if workflow == "rolling_validation" and len(candidates) != 1:
            raise ValueError("rolling validation requires exactly one configured policy")

        for window_id, window in enumerate(windows, start=1):
            timing = os.environ.get("LO2CIN4BT_WFA_TASK_TIMING") == "1"
            preparation_started = time.perf_counter() if timing else 0.0
            train_warmup = self._required_warmup_sessions(window["train_start"])
            test_warmup = self._required_warmup_sessions(window["test_start"])
            self._warmup_projection_evidence.extend(
                [
                    {
                        "window_id": window_id,
                        "scope": "train",
                        **train_warmup,
                    },
                    {
                        "window_id": window_id,
                        "scope": "test",
                        **test_warmup,
                    },
                ]
            )
            train_data = self._slice_market_data(
                window["train_start"],
                window["train_end"],
                warmup_sessions=int(train_warmup["required_execution_sessions"]),
            )
            test_data = self._slice_market_data(
                window["test_start"],
                window["test_end"],
                warmup_sessions=int(test_warmup["required_execution_sessions"]),
            )
            if self._control_frame(train_data).empty or self._control_frame(test_data).empty:
                continue
            oos_cache: Dict[str, Dict[str, Any]] = {}
            selected_is_cache: Dict[tuple, Any] = {}

            if timing:
                logging.getLogger("lo2cin4bt.wfa_timing").info("WFA_TASK_TIMING window=%s phase=window_preparation seconds=%.6f", window_id, time.perf_counter() - preparation_started)
            train_started = time.perf_counter() if timing else 0.0

            train_results, train_backend = self._run_train_candidates(
                candidates=candidates,
                train_data=train_data,
                train_size=self._evaluation_decision_bar_count(
                    window["train_start"], window["train_end"]
                ),
                window_id=window_id,
                evaluation_start=window["train_start"],
                evaluation_end=window["train_end"],
            )
            if timing:
                logging.getLogger("lo2cin4bt.wfa_timing").info("WFA_TASK_TIMING window=%s phase=train_outer seconds=%.6f", window_id, time.perf_counter() - train_started)
            train_backend_counts[train_backend] = (
                train_backend_counts.get(train_backend, 0) + 1
            )
            for item in train_results:
                diagnostic_rows.append(
                    self._candidate_row(
                        window_id=window_id,
                        window=window,
                        candidate=item["candidate"],
                        metrics=item["metrics"],
                        viability=item["viability"],
                        train_backend=train_backend,
                    )
                )

            for objective in self.objectives:
                outcome_details = {"window_id": window_id, "objective": objective,
                    "candidate_count": len(candidates),
                    **{key: str(window[key]) for key in ("train_start", "train_end", "test_start", "test_end")}}
                for diagnostic, train in zip(diagnostic_rows[-len(train_results):], train_results, strict=True):
                    if train.get('linked_backtest_run_id'):
                        diagnostic.update(linked_backtest_run_id=train['linked_backtest_run_id'],
                            linked_backtest_id=train['candidate']['candidate_id'], result_materialization=self._train_retention(train))
                if workflow == "rolling_validation":
                    if len(train_results) != 1:
                        raise ValueError("rolling validation requires exactly one training result")
                    selected = dict(train_results[0])
                    selected["fixed_policy"] = True
                    status = "fixed_policy"
                else:
                    try:
                        selected = self._select_candidate(train_results, objective)
                    except _NoSelectionOutcome as outcome:
                        selection_outcomes.append({**outcome_details, "status":"not_selected", "reason":outcome.reason, "rankable_count":outcome.rankable_count})
                        continue
                    status = "selected"
                selection_outcomes.append({**outcome_details, "status":status, "reason":None,
                    "rankable_count": selected.get("selection_pool_metadata", {}).get("rankable_count")})
                child = selected.get("cash_child") or {}
                request_hash = selected.get("_wfa_train_request_hash") or (child.get("native_request") or {}).get("request_hash")
                cache_key = (selected["candidate"]["candidate_id"], id(selected["candidate"]),
                             request_hash, self._train_retention(selected))
                if cache_key not in selected_is_cache:
                    materialized = self._materialize_selected_train_result(
                        selected=selected,
                        train_data=train_data,
                        train_size=self._evaluation_decision_bar_count(
                            window["train_start"], window["train_end"]
                        ),
                        window_id=window_id,
                        evaluation_start=window["train_start"],
                        evaluation_end=window["train_end"],
                    )
                    selected_is_cache[cache_key] = materialized
                selection_metadata = selected.get("selection_pool_metadata")
                materialized = selected_is_cache[cache_key]
                selected = dict(materialized)
                if selection_metadata is not None:
                    selected["selection_pool_metadata"] = selection_metadata
                validation = getattr(selected["train_result"], "validation_report", {})
                cache = (
                    validation.get("derived_bar_cache")
                    if isinstance(validation, dict)
                    else None
                )
                if (
                    isinstance(cache, dict)
                    and cache not in self._derived_bar_cache_evidence
                ):
                    self._derived_bar_cache_evidence.append(copy.deepcopy(cache))
                compact_cache = selected.get("derived_bar_cache")
                if (
                    isinstance(compact_cache, dict)
                    and compact_cache not in self._derived_bar_cache_evidence
                ):
                    self._derived_bar_cache_evidence.append(
                        copy.deepcopy(compact_cache)
                    )
                oos_cache_hit = self._candidate_cache_key(selected["candidate"]) in oos_cache if timing else False
                oos_started = time.perf_counter() if timing else 0.0
                cached_oos = self._oos_result_for_candidate(
                    cache=oos_cache,
                    candidate=selected["candidate"],
                    test_data=test_data,
                    evaluation_start=window["test_start"],
                    evaluation_end=window["test_end"],
                )
                if timing:
                    logging.getLogger("lo2cin4bt.wfa_timing").info("WFA_TASK_TIMING window=%s phase=oos_outer cache_hit=%s seconds=%.6f", window_id, oos_cache_hit, time.perf_counter() - oos_started)
                test_result = copy.deepcopy(cached_oos["result"])
                backtest_id = self._window_backtest_id(
                    window_id=window_id,
                    objective=objective,
                    params=selected["candidate"]["params"],
                )
                self._tag_window_backtest_result(
                    test_result,
                    backtest_id=backtest_id,
                    window_id=window_id,
                    objective=objective,
                    window=window,
                    params=selected["candidate"]["params"],
                    workflow=workflow,
                )
                selected_rows.append(
                    self._selected_row(
                        window_id=window_id,
                        window=window,
                        objective=objective,
                        selected=selected,
                        test_result=test_result,
                        oos_metrics=dict(cached_oos["metrics"]),
                        candidate_count=len(candidates),
                        total_candidate_count=len(all_candidates),
                        candidate_budget_metadata=budget_metadata,
                        workflow=workflow,
                    )
                )
                window_backtests.append(
                    {
                        "window_id": window_id,
                        "objective": objective,
                        "backtest_id": backtest_id,
                        "params": selected["candidate"]["params"],
                        "is_equity_curve": selected["train_result"].equity_curve,
                        "oos_equity_curve": test_result.equity_curve,
                        "oos_portfolio_snapshot": self._portfolio_snapshot(test_result),
                        "oos_result": test_result,
                    }
                )

        selected_frame = pd.DataFrame(selected_rows) if selected_rows else pd.DataFrame(columns=["window_id", "objective", "linked_backtest_run_id", "linked_backtest_id"])
        diagnostic_frame = pd.DataFrame(diagnostic_rows)
        return UnifiedPortfolioWFAResult(
            selected_optimum=selected_frame,
            candidate_diagnostics=diagnostic_frame,
            window_backtests=window_backtests,
            metadata={
                "schema_version": "unified_portfolio_wfa_result.v1",
                "workflow": workflow,
                "research_mode": ("fixed_policy_validation" if workflow == "rolling_validation" else "is_optimization" if len(all_candidates) > 1 else "fixed_parameter_validation"),
                "row_contract": "selected_optimum_per_window",
                "objectives": self.objectives,
                "candidate_count": len(candidates),
                "total_candidate_count": len(all_candidates),
                **budget_metadata,
                "windowing": self._last_windowing_metadata,
                "evaluation_interval": copy.deepcopy(
                    self._evaluation_interval_metadata
                ),
                "annualization": copy.deepcopy(self._metrics_annualization),
                "warmup_projection": copy.deepcopy(self._warmup_projection_evidence),
                "derived_bar_cache_evidence": copy.deepcopy(
                    self._derived_bar_cache_evidence
                ),
                "selection_constraints": self.selection_constraints,
                "acceptance_config": self._effective_acceptance_config(),
                "selection_outcomes": selection_outcomes,
                "window_count": len(windows),
                "train_backend_counts": train_backend_counts,
                "market_data_bundle_id": self.market_data_bundle.bundle_id,
                "market_data_bundle_hash": self.market_data_bundle.content_hash,
                "market_data_bundle_manifest": str(
                    self.market_data_bundle.manifest_path
                ),
                "diagnostic_artifacts": ["candidate_diagnostics"],
                "candidate_artifact_indexes": list(self._candidate_artifact_indexes),
                "native_train_batches": list(self._native_train_batches),
                "cash_train_batches": list(self._cash_train_batches),
                "source_context": copy.deepcopy(self.source_context),
                "legacy_grid_detected": False,
            },
        )

    @staticmethod
    def _effective_context_record(
        *, candidate_id: str, raw_result: Any
    ) -> Dict[str, Any]:
        """Expose producer metadata without manufacturing missing identity fields."""
        if isinstance(raw_result, dict):
            source: Dict[str, Any] = raw_result
        else:
            report = getattr(raw_result, "validation_report", None)
            source = report if isinstance(report, dict) else {}
        nested = source.get("raw_result")
        if isinstance(nested, dict) and (
            "effective_scoring_context.v1" in nested
            or "execution_identity" in nested
        ):
            source = nested
        record: Dict[str, Any] = {"candidate_id": candidate_id}
        for field in (
            "execution_identity",
            "effective_scoring_context.v1",
            "projection_admission",
            "score_grid",
            "fold_id",
            "candidate_index",
        ):
            if field in source:
                record[field] = source[field]
        return record

    @classmethod
    def _validate_effective_context_results(
        cls,
        *,
        candidates: List[Dict[str, Any]],
        requests: List[Dict[str, Any]],
        raw_results: List[Any],
        fold_id: str,
        require_batch_plan: bool,
        independently_planned: bool = False,
    ) -> WFAFoldEffectiveContextValidation:
        if len(raw_results) != len(candidates):
            raise ValueError(
                "WFA effective-context result cardinality does not match candidates"
            )
        records = [
            cls._effective_context_record(
                candidate_id=validate_canonical_candidate_id(
                    candidate.get("candidate_id")
                ),
                raw_result=raw_result,
            )
            for candidate, raw_result in zip(candidates, raw_results)
        ]
        evidence = validate_wfa_fold_effective_contexts(
            records,
            fold_id=fold_id,
            expected_requests=requests,
            expected_candidate_order=[record["candidate_id"] for record in records],
            require_batch_plan=require_batch_plan,
            independently_planned=independently_planned,
        )
        payload = asdict(evidence)
        for raw_result in raw_results:
            if isinstance(raw_result, dict):
                raw_result["wfa_effective_context_validation"] = copy.deepcopy(payload)
            else:
                report = getattr(raw_result, "validation_report", None)
                if not isinstance(report, dict):
                    raise ValueError(
                        "WFA supported result does not expose a mutable validation report"
                    )
                report["wfa_effective_context_validation"] = copy.deepcopy(payload)
        return evidence

    @staticmethod
    def _ensure_supported_effective_context_capacity(
        *,
        supported: bool,
        candidate_count: int,
        chunk_size: int,
        execute: Any = None,
    ) -> Any:
        if supported and chunk_size < candidate_count:
            raise WFAEffectiveContextUnsupportedError(
                "WFA supported effective-context comparison set requires one complete "
                "Rust batch; configured chunk capacity would split batch_plan_hash"
            )
        return execute() if callable(execute) else None

    def _effective_context_route_supported(
        self, engine_request: Dict[str, Any]
    ) -> bool:
        return _supports_rust_effective_context_route(
            engine_request, self.market_data_bundle.read_manifest()
        )

    def _effective_context_requests_for_candidates(
        self,
        *,
        candidates: List[Dict[str, Any]],
        run_scope: str,
        market_data: Dict[str, pd.DataFrame],
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> tuple[List[Dict[str, Any]], bool]:
        requests = [
            self._candidate_engine_request(
                candidate,
                run_scope=run_scope,
                market_data=market_data,
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
            )
            for candidate in candidates
        ]
        supported = [
            self._effective_context_route_supported(request) for request in requests
        ]
        if any(supported) and not all(supported):
            raise WFAEffectiveContextUnsupportedError(
                "WFA comparison set mixes sealed effective-context and legacy routes"
            )
        return requests, bool(supported) and all(supported)

    def _run_train_candidates(
        self,
        *,
        candidates: List[Dict[str, Any]],
        train_data: Dict[str, pd.DataFrame],
        train_size: int,
        window_id: int,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> tuple[List[Dict[str, Any]], str]:
        requests, supported = self._effective_context_requests_for_candidates(
            candidates=candidates,
            run_scope="validation_train_window",
            market_data=train_data,
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
        )
        if "perpetual_execution_spec" in requests[0].get("simulation", {}):
            self._validate_perpetual_consumer_requirements(supported_effective_context=supported)
        if "cash_quantity_capability" in requests[0].get("simulation", {}):
            return self._run_cash_train_candidates(
                candidates, train_data, train_size, window_id, evaluation_start, evaluation_end,
                prepared_requests=requests, verify_effective_context=supported,
            )
        capability = preflight_execution_capability(
            requests[0],
            candidate_count=len(candidates),
            direct_artifacts_enabled=self.artifact_output_dir is not None,
        )
        if supported:
            first_config = self._candidate_engine_config(
                candidates[0],
                run_scope="validation_train_window",
                market_data=train_data,
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
                prepared_request=requests[0],
            )
            self._ensure_supported_effective_context_capacity(
                supported=True,
                candidate_count=len(candidates),
                chunk_size=self._rust_batch_chunk_size(
                    candidate_count=len(candidates),
                    portfolio_config=first_config,
                ),
            )
        if capability.result_materialization == "full":
            results = self._run_candidates_with_rust(
                candidates=candidates,
                market_data=train_data,
                run_id_base=f"wfa_train_window_{window_id:03d}",
                run_scope="validation_train_window",
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
            )
            if not results or len(results) != len(candidates):
                raise RuntimeError("WFA full train candidate execution was incomplete")
            if supported:
                self._validate_effective_context_results(
                    candidates=candidates,
                    requests=requests,
                    raw_results=results,
                    fold_id=f"train-fold-{window_id}",
                    require_batch_plan=True,
                )
            return [
                self._train_item(
                    candidate=candidate,
                    train_result=train_result,
                    train_size=train_size,
                    evaluation_start=evaluation_start,
                    evaluation_end=evaluation_end,
                )
                for candidate, train_result in zip(candidates, results)
            ], self._train_backend_label(results)
        compact_rows = self._run_candidate_summaries_with_rust(
            candidates=candidates,
            market_data=train_data,
            run_id_base=f"wfa_train_window_{window_id:03d}",
            run_scope="validation_train_window",
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
            window_id=window_id,
            prepared_requests=requests,
        )
        if compact_rows is not None:
            if supported:
                self._validate_effective_context_results(
                    candidates=candidates,
                    requests=requests,
                    raw_results=compact_rows,
                    fold_id=f"train-fold-{window_id}",
                    require_batch_plan=True,
                )
            items = [
                self._compact_train_item(
                    candidate=candidate,
                    row=row,
                    train_size=train_size,
                )
                for candidate, row in zip(candidates, compact_rows)
            ]
            for item, request in zip(items, requests, strict=True):
                item["_wfa_train_request_hash"] = request.get("request_hash")
            backends = {
                str(row.get("accounting_fast_path") or "").strip()
                for row in compact_rows
            }
            if len(backends) != 1 or not next(iter(backends)):
                raise ValueError("WFA compact rows have inconsistent backend identity")
            return items, next(iter(backends))

        raise RuntimeError(
            "unsupported_validation_engine_request_shape: Rust did not return "
            "train-window artifacts; WFA has no Python engine fallback"
        )

    def _cash_train_item(self, candidate, child, train_size):
        performance = child.get("cash_performance") or {}
        if child.get("Backtest_id") != candidate.get("candidate_id") or performance.get("candidate_id") != candidate.get("candidate_id"):
            raise ValueError("cash WFA native candidate identity differs")
        native = performance.get("metrics") or {}
        annualization = native.get("Annualization")
        if (not isinstance(annualization, dict) or annualization.get("schema_version") != "metrics_annualization.v1"
                or annualization.get("periods_per_year") != performance.get("time_unit")
                or annualization.get("risk_free_rate_annual") != performance.get("risk_free_rate")):
            raise ValueError("cash WFA native annualization differs")
        if getattr(self, "_metrics_annualization", {}) and self._metrics_annualization != annualization:
            raise ValueError("cash WFA native annualization changed within run")
        self._metrics_annualization = copy.deepcopy(annualization)
        mapping = (("total_return", "Total_return"), ("sharpe", "Sharpe"), ("calmar", "Calmar"), ("max_drawdown", "Max_drawdown"))
        if any(key not in native or isinstance(native[key], bool) for _, key in mapping):
            raise ValueError("cash WFA native metrics missing")
        metrics = {name: self._finite_float(native[key]) for name, key in mapping}
        if (metrics["total_return"] is None or metrics["max_drawdown"] is None
                or any(native[key] is not None and metrics[name] is None for name, key in mapping)):
            raise ValueError("cash WFA native metrics invalid")
        evidence = performance.get("wfa_viability") or {}
        if (evidence.get("schema_version") != "cash_wfa_viability.v1"
                or evidence.get("activity_semantics") != "distinct_scored_sessions_with_executed_fills"
                or evidence.get("exposure_semantics") != "session_close_position_or_executed_fill"
                or evidence.get("returns_semantics") != "native_session_close_returns_excluding_first_anchor"):
            raise ValueError("cash WFA native viability evidence missing")
        active, exposed, sessions, nonzero = (evidence.get(key) for key in
            ("active_executed_session_count", "exposed_session_count", "scored_session_count", "nonzero_return_days"))
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in (active, exposed, sessions, nonzero)) or sessions == 0 or exposed > sessions or active > sessions or nonzero > sessions:
            raise ValueError("cash WFA native viability counts invalid")
        exposure = None if isinstance(evidence.get("exposure_ratio"), bool) else self._finite_float(evidence.get("exposure_ratio"))
        if exposure is None or abs(exposure - exposed / sessions) > 1e-12:
            raise ValueError("cash WFA native viability exposure invalid")
        if train_size <= 0:
            raise ValueError("cash WFA train size invalid")
        candidate_config = candidate.get("config", {})
        candidate_params = candidate.get("params", {})
        max_lookback = self._strategy_max_lookback_days(candidate_config, candidate_params)
        calendar_incomplete = False
        calendar_points = self._calendar_return_required_month_ends(candidate_config, candidate_params)
        native_window = ((child.get("native_request") or {}).get("workflow") or {})
        if calendar_points and native_window.get("run_scope") not in {"validation_train_window", "validation_test_window"}:
            raise ValueError("calendar-return viability requires the native workflow window")
        gate_train_size = train_size
        if calendar_points and native_window.get("run_scope") == "validation_train_window":
            # Native viability counts scored sessions only; warmup rows must
            # not enlarge the selection constraint's training denominator.
            gate_train_size = sessions
            bounds = native_window.get("window") or {}
            start, end = str(bounds.get("start") or ""), str(bounds.get("end") or "")
            calendar_span = self._calendar_return_max_session_span(
                self._ordered_session_labels, start, end, calendar_points
            )
            calendar_incomplete = calendar_span is None
            if calendar_span is not None:
                max_lookback = max(max_lookback, calendar_span)
        constraints = self.selection_constraints
        reasons = []
        if constraints.get("enabled"):
            if calendar_incomplete:
                reasons.append("calendar_month_end_lookback_unavailable")
            min_active = int(constraints.get("min_is_active_rebalances") or 0)
            min_exposure = float(constraints.get("min_is_exposure_ratio") or 0)
            min_nonzero = int(constraints.get("min_is_nonzero_return_days") or 0)
            max_fraction = float(constraints.get("max_lookback_fraction_of_train") or 0)
            if active < min_active:
                reasons.append(f"is_active_rebalances_below_{min_active}")
            if exposure < min_exposure:
                reasons.append(f"is_exposure_ratio_below_{min_exposure:g}")
            if nonzero < min_nonzero:
                reasons.append(f"is_nonzero_return_days_below_{min_nonzero}")
            if max_fraction > 0 and max_lookback / gate_train_size > max_fraction:
                reasons.append(f"lookback_fraction_above_{max_fraction:g}")
        viability = {"passed": not reasons, "reasons": reasons or (["meets_selection_constraints"] if constraints.get("enabled") else ["selection_constraints_disabled"]),
                     "active_rebalance_count": active, "exposure_ratio": exposure, "nonzero_return_days": nonzero, "max_lookback": max_lookback,
                     "activity_semantics": evidence["activity_semantics"]}
        return {"candidate": candidate, "train_result": None, "cash_child": child, "metrics": metrics, "viability": viability}

    def _run_cash_train_candidates(
        self, candidates, train_data, train_size, window_id, evaluation_start, evaluation_end,
        prepared_requests=None, *, verify_effective_context=False,
    ):
        if self.artifact_output_dir is None:
            raise RuntimeError("cash WFA requires managed artifact output")
        requests = prepared_requests if prepared_requests is not None else [self._candidate_engine_request(c, run_scope="validation_train_window", market_data=train_data, evaluation_start=evaluation_start, evaluation_end=evaluation_end) for c in candidates]
        if len(requests) != len(candidates):
            raise ValueError("cash WFA prepared request count differs")
        first = self._candidate_engine_config(candidates[0], run_scope="validation_train_window", market_data=train_data, evaluation_start=evaluation_start, evaluation_end=evaluation_end, prepared_request=requests[0])
        size = self._rust_batch_chunk_size(candidate_count=len(candidates), portfolio_config=first)
        bridge = UnifiedBacktestRunnerBacktester()
        items = []
        if verify_effective_context:
            self._ensure_supported_effective_context_capacity(
                supported=True, candidate_count=len(candidates), chunk_size=size,
            )
        for index, start in enumerate(range(0, len(candidates), size)):
            chunk = candidates[start:start + size]
            chunk_requests = requests[start:start + len(chunk)]
            request = copy.deepcopy(chunk_requests[0])
            preflight_execution_capability(request, candidate_count=len(chunk), direct_artifacts_enabled=True, requested_materialization="full")
            variants = [{"config": self._candidate_engine_config(c, run_scope="validation_train_window", market_data=train_data, evaluation_start=evaluation_start, evaluation_end=evaluation_end, prepared_request=r), "candidate_id":c["candidate_id"]} for c, r in zip(chunk, chunk_requests, strict=True)]
            owner = self.oos_artifact_owner_resolver(request) if getattr(self, "oos_artifact_owner_resolver", None) else None
            root = Path(owner["managed_root"]) if owner else self.artifact_output_dir / f"wfa_train_window_{window_id:03d}" / f"chunk_{index + 1:03d}"
            batch = bridge.try_run_rust_matrix_batch(variants=variants, market_data=train_data, market_data_bundle=self.market_data_bundle, engine_request=copy.deepcopy(request),
                portfolio_config=variants[0]["config"], cache_dir=None, export_config={"output_dir":str(root), "rust_direct_artifacts":True}, result_materialization="full")
            if batch is None or len(batch[0]) != len(chunk) or len(batch[1]) != len(chunk):
                raise RuntimeError("cash WFA full train candidate execution incomplete")
            if verify_effective_context:
                # The cash coordinator executes proven candidates independently.
                # Compare true Rust contexts across every child before ranking.
                self._validate_effective_context_results(
                    candidates=chunk, requests=chunk_requests, raw_results=batch[0],
                    fold_id=f"train-fold-{window_id}", require_batch_plan=False,
                    independently_planned=True,
                )
            saved_children = []
            for candidate, child, expected in zip(chunk, batch[0], chunk_requests, strict=True):
                request = copy.deepcopy(expected)
                if child.get("engine_request_hash") != request.get("request_hash"):
                    raise ValueError("cash WFA train request identity differs")
                child["native_request"] = request
                item = self._cash_train_item(candidate, child, train_size)
                if owner:
                    item["linked_backtest_run_id"] = owner["run_id"]
                items.append(item)
                saved_children.append({"request":request, "cash_performance":child["cash_performance"],
                    "cash_native_validation":child["cash_native_validation"],
                    "cash_ledger_result":asdict(child["cash_ledger_result"]),
                    "cash_valuation_result":asdict(child["cash_valuation_result"]),
                    "exported_files":list(child.get("exported_files") or []),
                    "metrics_artifacts":list(child.get("metrics_artifacts") or []), "replay_inputs":copy.deepcopy(child.get("replay_inputs")),
                    "cash_runtime_reason":child.get("_cash_runtime_reason"), "cash_terminal_decision":copy.deepcopy(child.get("_cash_terminal_decision")), "market_data_bundle_hash":child.get("_market_data_bundle_hash")})
            self._cash_train_batches.append({"owner":owner, "managed_root":str(root), "children":saved_children, "exported_files":list(batch[2])})
        return items, "rust_cash_account"

    @staticmethod
    def _train_retention(train):
        return "full" if train.get("cash_child") is not None else "summary_only"

    @staticmethod
    def _cash_result_adapter(child):
        from types import SimpleNamespace
        from runtime_contracts.windows_path_io import io_path
        performance = child["cash_performance"]
        config = copy.deepcopy(child["config"])
        config["strategy_id"] = child["Backtest_id"]
        validation_report = {
            "result_validation": child["cash_native_validation"],
            **{
                field: child[field]
                for field in ("execution_identity", "effective_scoring_context.v1", "projection_admission",
                              "score_grid", "wfa_effective_context_validation")
                if field in child
            },
        }
        return SimpleNamespace(strategy_id=child["Backtest_id"], config=config, account_model="cash_spot",
            equity_curve=pd.read_parquet(io_path(Path(performance["equity_curve"]["path"]))),
            cash_child=child, native_request=child.get("native_request"), validation_report=validation_report)

    def _materialize_selected_train_result(
        self,
        *,
        selected: Dict[str, Any],
        train_data: Dict[str, pd.DataFrame],
        train_size: int,
        window_id: int,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> Dict[str, Any]:
        if selected.get("train_result") is not None:
            return selected
        if selected.get("cash_child") is not None:
            materialized = dict(selected)
            materialized["train_result"] = self._cash_result_adapter(selected["cash_child"])
            return materialized
        if selected.get('native_summary_only'):
            materialized = dict(selected)
            materialized['train_result'] = selected['summary_adapter']
            return materialized
        candidate = selected["candidate"]
        results = self._run_candidates_with_rust(
            candidates=[candidate],
            market_data=train_data,
            run_id_base=f"wfa_train_selected_window_{window_id:03d}",
            run_scope="validation_train_window",
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
        )
        if not results or len(results) != 1:
            raise RuntimeError("WFA selected train candidate replay was incomplete")
        selected_request = self._candidate_engine_request(
            candidate,
            run_scope="validation_train_window",
            market_data=train_data,
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
        )
        if self._effective_context_route_supported(selected_request):
            self._validate_effective_context_results(
                candidates=[candidate],
                requests=[selected_request],
                raw_results=results,
                fold_id=f"train-fold-{window_id}",
                require_batch_plan=False,
            )
        materialized = dict(selected)
        materialized.update(
            self._train_item(
                candidate=candidate,
                train_result=results[0],
                train_size=train_size,
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
            )
        )
        return materialized

    def _run_candidate_summaries_with_rust(
        self,
        *,
        candidates: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        run_id_base: str,
        run_scope: str,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
        window_id: int = 0,
        prepared_requests: Optional[List[Dict[str, Any]]] = None,
    ) -> Optional[List[Dict[str, Any]]]:
        if not candidates:
            return None
        requests = prepared_requests if prepared_requests is not None else [
            self._candidate_engine_request(candidate, run_scope=run_scope, market_data=market_data,
                evaluation_start=evaluation_start, evaluation_end=evaluation_end)
            for candidate in candidates
        ]
        if len(requests) != len(candidates):
            raise ValueError("WFA prepared request count differs")
        variants = [
            {
                "config": self._candidate_engine_config(
                    candidate,
                    run_scope=run_scope,
                    market_data=market_data,
                    evaluation_start=evaluation_start,
                    evaluation_end=evaluation_end,
                    prepared_request=request,
                ),
                "suffix": self._semantic_combo_suffix(candidate.get("params", {})),
                "candidate_id": validate_canonical_candidate_id(
                    candidate.get("candidate_id")
                ),
            }
            for candidate, request in zip(candidates, requests, strict=True)
        ]
        first_config = dict(cast(Dict[str, Any], variants[0]["config"]))
        base_request = requests[0]
        if 'perpetual_execution_spec' in base_request.get('simulation', {}):
            preflight_execution_capability(base_request, candidate_count=len(candidates),
                direct_artifacts_enabled=self.artifact_output_dir is not None,
                requested_materialization='summary_only')
        bridge = UnifiedBacktestRunnerBacktester()
        chunk_size = self._rust_batch_chunk_size(
            candidate_count=len(variants),
            portfolio_config=first_config,
        )
        rows: List[Dict[str, Any]] = []
        if self.artifact_output_dir is None:
            raise RuntimeError(
                "WFA summary execution requires a managed artifact_output_dir"
            )
        for chunk_index, start in enumerate(range(0, len(variants), chunk_size)):
            chunk = variants[start : start + chunk_size]
            chunk_config = dict(cast(Dict[str, Any], chunk[0]["config"]))
            chunk_output_dir = (
                self.artifact_output_dir / run_id_base / f"chunk_{chunk_index + 1:03d}"
            )
            owner = None
            if 'perpetual_execution_spec' in base_request.get('simulation', {}) and self.oos_artifact_owner_resolver:
                owner_request = requests[start]
                owner = self.oos_artifact_owner_resolver(owner_request)
                chunk_output_dir = Path(owner['managed_root'])
            chunk_progress = _wfa_chunk_progress_callback(
                getattr(self, "progress_callback", None), window_id=window_id,
                chunk_index=chunk_index + 1, offset=start, candidate_total=len(candidates),
            )
            batch = bridge.try_run_rust_matrix_batch(
                variants=chunk,
                market_data=market_data,
                market_data_bundle=self.market_data_bundle,
                engine_request=copy.deepcopy(base_request),
                portfolio_config=chunk_config,
                cache_dir=None,
                export_config={
                    "output_dir": str(chunk_output_dir),
                    "rust_direct_artifacts": True,
                },
                run_id_base=f"{run_id_base}_summary_{chunk_index + 1:03d}",
                result_materialization="summary_only",
                **({"progress_callback": chunk_progress} if chunk_progress else {}),
            )
            if batch is None:
                return None
            chunk_results, chunk_rows, chunk_exports = batch
            if chunk_results or len(chunk_rows) != len(chunk):
                raise RuntimeError(
                    "WFA compact train batch returned full results or incomplete coverage"
                )
            self._register_candidate_artifact_index(
                chunk_exports,
                chunk_output_dir=chunk_output_dir,
                managed_owner_root=Path(owner['managed_root']) if owner else None,
            )
            if owner:
                publication = dict(chunk_rows[0].pop('_native_replay_batch'))
                publication['owner'] = owner
                self._native_train_batches.append(publication)
                for row in chunk_rows:
                    row['linked_backtest_run_id'] = owner['run_id']
            for variant, row in zip(chunk, chunk_rows):
                expected = validate_canonical_candidate_id(variant["candidate_id"])
                actual = validate_canonical_candidate_id(row.get("strategy_id"))
                if (
                    actual != expected
                    or row.get("result_materialization") != "summary_only"
                ):
                    raise ValueError("WFA compact train candidate identity mismatch")
                rows.append(dict(row))
        return rows

    def _register_candidate_artifact_index(
        self,
        exported_files: List[str],
        *,
        chunk_output_dir: Path,
        managed_owner_root: Optional[Path] = None,
    ) -> None:
        if self.artifact_output_dir is None:
            raise RuntimeError("WFA artifact root is unavailable")
        root = (managed_owner_root or self.artifact_output_dir).resolve()
        chunk_root = chunk_output_dir.resolve()
        if not chunk_root.is_relative_to(root):
            raise ValueError("WFA chunk artifact directory escaped its managed root")
        indexes: List[Path] = []
        for raw_path in exported_files:
            path = Path(raw_path).resolve()
            if not path.is_relative_to(chunk_root):
                raise ValueError("WFA candidate artifact escaped its managed chunk")
            if path.name == "candidate_detail_index.parquet" or path.name.endswith("_candidate_detail_index.parquet"):
                indexes.append(path)
        if len(indexes) != 1:
            raise RuntimeError(
                "WFA summary batch must publish exactly one candidate detail index"
            )
        relative_path = indexes[0].relative_to(root).as_posix()
        if managed_owner_root is None and relative_path not in self._candidate_artifact_indexes:
            self._candidate_artifact_indexes.append(relative_path)

    def _oos_result_for_candidate(
        self,
        *,
        cache: Dict[str, Dict[str, Any]],
        candidate: Dict[str, Any],
        test_data: Dict[str, pd.DataFrame],
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> Dict[str, Any]:
        cache_key = self._candidate_cache_key(candidate)
        cached = cache.get(cache_key)
        if cached is not None:
            return cached
        results = self._run_candidates_with_rust(
            candidates=[candidate],
            market_data=test_data,
            run_id_base=f"wfa_oos_{cache_key[:12]}",
            run_scope="validation_test_window",
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
        )
        if not results:
            raise RuntimeError(
                "unsupported_validation_engine_request_shape: Rust did not return "
                "OOS-window artifacts; WFA has no Python engine fallback"
            )
        result = results[0]
        if getattr(result, "account_model", None) == "cash_spot":
            # The cash bridge already compared this request against the returned
            # native identity before attaching it to the child.
            oos_request = copy.deepcopy(result.cash_child["native_request"])
        else:
            oos_request = self._candidate_engine_request(
                candidate,
                run_scope="validation_test_window",
                market_data=test_data,
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
            )
        if self._effective_context_route_supported(oos_request):
            self._validate_effective_context_results(
                candidates=[candidate],
                requests=[oos_request],
                raw_results=[result],
                fold_id=f"oos-{validate_canonical_candidate_id(candidate.get('candidate_id'))}",
                require_batch_plan=False,
            )
        if getattr(result, "account_model", None) == "cash_spot":
            item = self._cash_train_item(candidate, result.cash_child, max(1, len(self._control_frame(test_data))))
            cached = {"result": result, "metrics": item["metrics"]}
            cache[cache_key] = cached
            return cached
        cached = {
            "result": result,
            "metrics": self._metrics(
                result.equity_curve,
                evaluation_start=evaluation_start,
                evaluation_end=evaluation_end,
                candidate_id=validate_canonical_candidate_id(result.strategy_id),
                native_result=result if getattr(result, "account_model", None) == "usdt_perpetual" else None,
            ),
        }
        cache[cache_key] = cached
        return cached

    def _validate_perpetual_consumer_requirements(self, *, supported_effective_context: bool) -> None:
        self._validate_perpetual_selection_requirements(self.selection_constraints, supported_effective_context)
        if self.artifact_output_dir is None:
            raise ValueError("perpetual validation requires managed persistent artifact_output_dir")

    @staticmethod
    def _validate_perpetual_selection_requirements(constraints, supported_effective_context):
        if supported_effective_context:
            raise ValueError("perpetual validation does not yet expose native as-of batch effective-context evidence")

    @classmethod
    def validate_input_admission(cls, request, workflow_config):
        if "perpetual_execution_spec" in request.get("simulation", {}):
            cls._validate_perpetual_selection_requirements(
                cls._selection_constraints_for_config(workflow_config), bool(_requested_asof_feature_ids(request)))

    def _run_candidates_with_rust(
        self,
        *,
        candidates: List[Dict[str, Any]],
        market_data: Dict[str, pd.DataFrame],
        run_id_base: str,
        run_scope: str,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> Optional[List[Any]]:
        if not candidates:
            return None
        requests = [self._candidate_engine_request(
            candidate, run_scope=run_scope, market_data=market_data,
            evaluation_start=evaluation_start, evaluation_end=evaluation_end,
        ) for candidate in candidates]
        variants = [
            {
                "config": self._candidate_engine_config(
                    candidate,
                    run_scope=run_scope,
                    market_data=market_data,
                    evaluation_start=evaluation_start,
                    evaluation_end=evaluation_end,
                    prepared_request=request,
                ),
                "suffix": self._semantic_combo_suffix(candidate.get("params", {})),
                "candidate_id": validate_canonical_candidate_id(
                    candidate.get("candidate_id")
                ),
            }
            for candidate, request in zip(candidates, requests, strict=True)
        ]
        first_config: Dict[str, Any] = dict(cast(Dict[str, Any], variants[0]["config"]))
        base_request = copy.deepcopy(requests[0])
        perpetual = "perpetual_execution_spec" in base_request.get("simulation", {})
        cash = "cash_quantity_capability" in base_request.get("simulation", {})
        if perpetual:
            self._validate_perpetual_consumer_requirements(
                supported_effective_context=self._effective_context_route_supported(base_request))
        bridge = UnifiedBacktestRunnerBacktester()
        chunk_size = self._rust_batch_chunk_size(
            candidate_count=len(variants),
            portfolio_config=first_config,
        )
        if perpetual:
            run_id_base = f"{run_id_base}:{base_request['request_hash']}"
        artifact_path_base = artifact_run_id_from_canonical_id(run_id_base) if perpetual else run_id_base
        owner = None
        if (perpetual or cash) and run_scope == "validation_test_window" and getattr(self, "oos_artifact_owner_resolver", None):
            owner = self.oos_artifact_owner_resolver(base_request)
        output_root = Path(owner["managed_root"]) if owner else self.artifact_output_dir
        results: List[Any] = []
        for chunk_index, start in enumerate(range(0, len(variants), chunk_size)):
            chunk = variants[start : start + chunk_size]
            if cash and output_root is None:
                raise RuntimeError("cash WFA requires managed artifact output")
            chunk_output_dir = (output_root if owner else output_root / artifact_path_base / f"chunk_{chunk_index + 1:03d}") if (perpetual or cash) else None
            chunk_config = dict(cast(Dict[str, Any], chunk[0]["config"]))
            batch = bridge.try_run_rust_matrix_batch(
                variants=chunk,
                market_data=market_data,
                market_data_bundle=self.market_data_bundle,
                engine_request=copy.deepcopy(base_request),
                portfolio_config=chunk_config,
                cache_dir=None,
                export_config=({"output_dir": str(chunk_output_dir)}
                               if (perpetual or cash) else {}),
                run_id_base=f"{run_id_base}_chunk_{chunk_index + 1:03d}",
            )
            if batch is None:
                return None
            chunk_results, _rows, _exported = batch
            if perpetual:
                self._register_candidate_artifact_index(_exported,
                    chunk_output_dir=chunk_output_dir, managed_owner_root=output_root if owner else None)
                if owner:
                    for result in chunk_results:
                        result.app_artifact_owner = dict(owner)
            if len(chunk_results) != len(chunk):
                return None
            if cash:
                converted = []
                for candidate, child, expected in zip(candidates[start:start + len(chunk)], chunk_results, requests[start:start + len(chunk)], strict=True):
                    request = copy.deepcopy(expected)
                    if child.get("engine_request_hash") != request.get("request_hash"):
                        raise ValueError("cash WFA OOS request identity differs")
                    child["native_request"] = request
                    child["exported_files"] = list(dict.fromkeys([*(child.get("exported_files") or []), *_exported]))
                    result = self._cash_result_adapter(child)
                    if owner:
                        result.app_artifact_owner = dict(owner)
                    converted.append(result)
                chunk_results = converted
            results.extend(chunk_results)
        if len(results) != len(candidates):
            return None
        return results

    @staticmethod
    def _rust_batch_chunk_size(
        *,
        candidate_count: int,
        portfolio_config: Dict[str, Any],
    ) -> int:
        if candidate_count <= 1:
            return max(1, candidate_count)
        execution = portfolio_config.get("execution")
        execution_cfg = execution if isinstance(execution, dict) else {}
        raw_size = execution_cfg.get("rust_batch_chunk_size")
        if raw_size is None:
            return min(candidate_count, 16)
        try:
            size = int(raw_size)
        except (TypeError, ValueError):
            return min(candidate_count, 16)
        return min(candidate_count, max(1, size))

    def _candidate_engine_config(
        self,
        candidate: Dict[str, Any],
        *,
        run_scope: str,
        market_data: Dict[str, pd.DataFrame],
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
        prepared_request: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        request = copy.deepcopy(prepared_request) if prepared_request is not None else self._candidate_engine_request(
            candidate,
            run_scope=run_scope,
            market_data=market_data,
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
        )
        strategy_config = strategy_run_from_engine_request(request)
        portfolio_config = (
            UnifiedBacktestRunnerBacktester._portfolio_config_from_normalized(
                strategy_config
            )
        )
        candidate_id = validate_canonical_candidate_id(candidate.get("candidate_id"))
        portfolio_config["strategy_id"] = candidate_id
        resolved_params = candidate.get("params")
        if isinstance(resolved_params, dict) and resolved_params:
            portfolio_config["resolved_params"] = dict(resolved_params)
        portfolio_config["engine_request_id"] = str(request.get("request_id") or "")
        portfolio_config["engine_request_hash"] = str(request.get("request_hash") or "")
        portfolio_config["engine_run_scope"] = run_scope
        search = getattr(self, "source_context", {}).get("allocation_search")
        if isinstance(search, dict):
            portfolio_config["_allocation_search_request"] = copy.deepcopy(request)
            portfolio_config["_allocation_search_target"] = {key: search[key] for key in ("target", "action_index") if key in search}
        return portfolio_config

    def _candidate_engine_request(
        self,
        candidate: Dict[str, Any],
        *,
        run_scope: str,
        market_data: Dict[str, pd.DataFrame],
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> Dict[str, Any]:
        config = copy.deepcopy(candidate.get("config") or self.strategy_config)
        platform = dict(config.get("platform") or {})
        platform["workflow_id"] = self.workflow_id
        config["platform"] = platform
        config["metricstracker"] = copy.deepcopy(self.metric_config)
        params = (
            candidate.get("params") if isinstance(candidate.get("params"), dict) else {}
        )
        close = self._control_frame(market_data)
        if not isinstance(close, pd.DataFrame) or close.empty:
            raise ValueError("Validation EngineRequest requires non-empty close data")
        history_timeline = self.execution_timeline.reindex(close.index)
        if history_timeline.isna().any().any():
            raise ValueError(
                "Validation EngineRequest history does not align with execution timeline"
            )
        history_start = str(history_timeline["session_label"].iloc[0])
        window = {
            "history_start": history_start,
            "start": evaluation_start.strftime("%Y-%m-%d"),
            "end": evaluation_end.strftime("%Y-%m-%d"),
        }
        candidate_id = validate_canonical_candidate_id(candidate.get("candidate_id"))
        request_id = f"{candidate_id}:{run_scope}:{window['start']}:{window['end']}"
        request = build_engine_request(
            config,
            request_id=request_id,
            run_scope=run_scope,
            resolved_parameters=params,
            window=window,
        )
        policy = ((request.get("simulation") or {}).get("cash_quantity_capability") or {}).get("stock_price_basis_policy") or {}
        from backtester.StockPriceBasisConfig_backtester import AUTHORING_VERSIONS, BOUND_VERSIONS, bind_request_source
        if policy.get("schema_version") in AUTHORING_VERSIONS | BOUND_VERSIONS:
            context = getattr(self, "bound_source_context", None)
            if not context:
                raise ValueError("stock source context missing")
            bound = context["engine_request"]["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"]
            bind_request_source(request, copy.deepcopy(bound), self.market_data_bundle.manifest_path)
        return request


    def _train_item(
        self,
        *,
        candidate: Dict[str, Any],
        train_result: Any,
        train_size: int,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
    ) -> Dict[str, Any]:
        metrics = self._metrics(
            train_result.equity_curve,
            evaluation_start=evaluation_start,
            evaluation_end=evaluation_end,
            candidate_id=validate_canonical_candidate_id(candidate.get("candidate_id")),
            native_result=train_result if getattr(train_result, "account_model", None) == "usdt_perpetual" else None,
        )
        viability = self._candidate_viability(
            candidate=candidate,
            train_result=train_result,
            train_size=train_size,
        )
        return {
            "candidate": candidate,
            "train_result": train_result,
            "metrics": metrics,
            "viability": viability,
        }

    @staticmethod
    def _native_perpetual_metrics(row, fields):
        metrics = {}
        for name, source in fields.items():
            if source not in row:
                raise ValueError(f"native perpetual performance missing {name}")
            value = row[source]
            if value is None and name in ("sharpe", "calmar"):
                metrics[name] = None
            elif isinstance(value, bool) or not isinstance(value, numbers.Real) or not math.isfinite(value):
                raise ValueError(f"native perpetual performance lacks finite {name}")
            else:
                metrics[name] = float(value)
        return metrics

    def _compact_train_item(
        self,
        *,
        candidate: Dict[str, Any],
        row: Dict[str, Any],
        train_size: int,
    ) -> Dict[str, Any]:
        candidate_id = validate_canonical_candidate_id(candidate.get("candidate_id"))
        if validate_canonical_candidate_id(row.get("strategy_id")) != candidate_id:
            raise ValueError("WFA compact row does not match candidate identity")
        if row.get('result_type') == 'usdt_perpetual':
            from types import SimpleNamespace
            performance = row['_native_performance']
            annualization = {'account_model':'usdt_perpetual', 'periods_per_year':performance['periods_per_year'],
                'risk_free_rate_annual':performance['risk_free_rate_annual'], 'valuation_projection':performance['valuation_projection']}
            if self._metrics_annualization and self._metrics_annualization != annualization:
                raise ValueError('native perpetual annualization changed within one run')
            self._metrics_annualization = annualization
            metrics = self._native_perpetual_metrics(row, {name:name for name in ("total_return", "sharpe", "calmar", "max_drawdown")})
            adapter = SimpleNamespace(account_model='usdt_perpetual', equity_curve=pd.DataFrame(),
                result_materialization='summary_only', native_summary=copy.deepcopy(row['_native_summary']))
            return {'candidate':candidate, 'train_result':None, 'native_summary_only':True, 'summary_adapter':adapter,
                'linked_backtest_run_id':row.get('linked_backtest_run_id'), 'metrics':metrics,
                'viability':self._candidate_viability(candidate=candidate,
                    train_result=adapter, train_size=train_size)}

        def required(name: str) -> float:
            value = self._finite_float(row.get(name))
            if value is None:
                raise ValueError(f"WFA compact row is missing finite {name}")
            return float(value)

        cagr = required("cagr")
        drawdown = required("max_drawdown")
        metrics: Dict[str, Optional[float]] = {
            "total_return": required("total_return"),
            "sharpe": required("sharpe"),
            "calmar": cagr / abs(drawdown) if abs(drawdown) > 1e-12 else None,
            "max_drawdown": drawdown,
        }
        max_lookback = self._strategy_max_lookback_days(
            candidate.get("config", {}), candidate.get("params", {})
        )
        if train_size <= 0:
            raise ValueError("WFA compact train_size must be positive")
        active_rebalances = int(row.get("rebalance_count") or 0)
        exposure_ratio = required("exposure_ratio")
        nonzero_return_days = int(row.get("nonzero_return_days") or 0)
        reasons: List[str] = []
        min_active = int(
            self.selection_constraints.get("min_is_active_rebalances") or 0
        )
        min_exposure = float(
            self.selection_constraints.get("min_is_exposure_ratio") or 0.0
        )
        min_nonzero = int(
            self.selection_constraints.get("min_is_nonzero_return_days") or 0
        )
        max_fraction = float(
            self.selection_constraints.get("max_lookback_fraction_of_train") or 0.0
        )
        if bool(self.selection_constraints.get("enabled")):
            if min_active > 0 and active_rebalances < min_active:
                reasons.append(f"is_active_rebalances_below_{min_active}")
            if min_exposure > 0.0 and exposure_ratio < min_exposure:
                reasons.append(f"is_exposure_ratio_below_{min_exposure:g}")
            if min_nonzero > 0 and nonzero_return_days < min_nonzero:
                reasons.append(f"is_nonzero_return_days_below_{min_nonzero}")
            if max_fraction > 0.0 and max_lookback / train_size > max_fraction:
                reasons.append(f"lookback_fraction_above_{max_fraction:g}")
        viability = {
            "passed": not reasons,
            "reasons": (
                reasons
                or (
                    ["meets_selection_constraints"]
                    if bool(self.selection_constraints.get("enabled"))
                    else ["selection_constraints_disabled"]
                )
            ),
            "active_rebalance_count": active_rebalances,
            "exposure_ratio": exposure_ratio,
            "nonzero_return_days": nonzero_return_days,
            "max_lookback": max_lookback,
        }
        return {
            "candidate": candidate,
            "train_result": None,
            "native_summary_only": row.get('result_type') == 'usdt_perpetual' and row.get('result_materialization') == 'summary_only',
            "linked_backtest_run_id": row.get('linked_backtest_run_id'),
            "metrics": metrics,
            "viability": viability,
            "derived_bar_cache": copy.deepcopy(row.get("derived_bar_cache")),
        }

    @staticmethod
    def _train_backend_label(results: List[Any]) -> str:
        for result in results:
            validation = getattr(result, "validation_report", {})
            if isinstance(validation, dict):
                fast_path = str(validation.get("accounting_fast_path") or "").strip()
                if fast_path:
                    return fast_path
        return "rust_batch"

    def _candidate_configs(self) -> List[Dict[str, Any]]:
        domains = self.strategy_config.get("parameter_domains", {})
        raw_metadata = self.strategy_config.get("metadata")
        metadata = dict(raw_metadata) if isinstance(raw_metadata, dict) else {}
        base_id = validate_base_strategy_id(metadata.get("strategy_id"))
        workflow_id = self.workflow_id
        if not isinstance(domains, dict) or not domains:
            return [
                {
                    "config": copy.deepcopy(self.strategy_config),
                    "params": {},
                    "candidate_id": canonical_candidate_id(base_id, workflow_id),
                }
            ]
        combinations = expand_parameter_combinations(domains)
        candidates: List[Dict[str, Any]] = []
        for params in combinations:
            suffix = canonical_parameter_suffix(params)
            candidate_id = canonical_candidate_id(base_id, workflow_id, suffix)
            search = getattr(self, "source_context", {}).get("allocation_search")
            if isinstance(search, dict):
                from backtester.StrategyRunConfig_backtester import materialize_wfa_allocation_candidate
                config = materialize_wfa_allocation_candidate(self.strategy_config, search, params["allocation_profile"])
            else:
                config = copy.deepcopy(self.strategy_config)
            candidates.append(
                {
                    "config": config,
                    "params": params,
                    "candidate_id": candidate_id,
                }
            )
        return candidates

    def _candidate_budget_metadata(
        self,
        all_candidates: List[Dict[str, Any]],
        candidates: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        # Legacy cap fields are ignored: WFA evaluates the complete finite domain.
        return {
            "candidate_budget": None,
            "candidate_budget_applied": False,
            "candidate_budget_policy": "full_grid",
            "candidate_budget_method": "full_grid",
            "candidate_budget_seed": None,
        }

    def _resolve_selection_constraints(self) -> Dict[str, Any]:
        return self._selection_constraints_for_config(self.wfa_config)

    @classmethod
    def _selection_constraints_for_config(cls, wfa_config) -> Dict[str, Any]:
        optimizer = (
            wfa_config.get("optimizer", {})
            if isinstance(wfa_config.get("optimizer"), dict)
            else {}
        )
        raw = optimizer.get("selection_constraints")
        if not isinstance(raw, dict):
            raw = wfa_config.get("selection_constraints")
        if not isinstance(raw, dict):
            raw = {}
        enabled = (
            cls._bool_config(raw.get("enabled"), default=False)
            if "enabled" in raw
            else bool(raw)
        )
        return {
            "enabled": enabled,
            "min_is_active_rebalances": cls._positive_int(
                raw.get("min_is_active_rebalances"), default=0
            ),
            "min_is_exposure_ratio": cls._nonnegative_float(
                raw.get("min_is_exposure_ratio"), default=0.0
            ),
            "min_is_nonzero_return_days": cls._positive_int(
                raw.get("min_is_nonzero_return_days"), default=0
            ),
            "max_lookback_fraction_of_train": cls._nonnegative_float(
                raw.get(
                    "max_lookback_fraction_of_train", raw.get("max_lookback_fraction")
                ),
                default=0.0,
            ),
        }

    def _candidate_selection_pool(
        self,
        train_results: List[Dict[str, Any]],
    ) -> tuple[List[Dict[str, Any]], Dict[str, Any]]:
        constraints_applied = bool(self.selection_constraints.get("enabled"))
        if not constraints_applied:
            return list(train_results), {
                "constraints_applied": False,
                "pool_count": len(train_results),
                "total_count": len(train_results),
            }
        passing = [
            item for item in train_results if self._required_viability(item)["passed"]
        ]
        return passing, {
            "constraints_applied": True,
            "pool_count": len(passing),
            "total_count": len(train_results),
        }

    @staticmethod
    def _required_viability(candidate_result: Dict[str, Any]) -> Dict[str, Any]:
        viability = candidate_result.get("viability")
        required_fields = {
            "passed",
            "reasons",
            "active_rebalance_count",
            "exposure_ratio",
            "nonzero_return_days",
            "max_lookback",
        }
        if not isinstance(viability, dict) or not required_fields.issubset(viability):
            raise ValueError(
                "WFA candidate viability evidence is missing or incomplete"
            )
        if not isinstance(viability["passed"], bool):
            raise ValueError("WFA candidate viability evidence requires boolean passed")
        if not isinstance(viability["reasons"], list):
            raise ValueError("WFA candidate viability evidence requires reasons list")
        return viability

    def _candidate_viability(
        self,
        *,
        candidate: Dict[str, Any],
        train_result: Any,
        train_size: int,
    ) -> Dict[str, Any]:
        snapshot = self._portfolio_snapshot(train_result)
        equity_curve = getattr(train_result, "equity_curve", pd.DataFrame())
        perpetual = getattr(train_result, "account_model", None) == "usdt_perpetual"
        active_rebalances = snapshot["active_rebalance_count"] if perpetual else int(snapshot["active_rebalance_count"])
        exposure_ratio = snapshot["exposure_ratio"] if perpetual else self._exposure_ratio(equity_curve)
        nonzero_return_days = snapshot["nonzero_return_days"] if perpetual else self._nonzero_return_days(equity_curve)
        max_lookback = self._strategy_max_lookback_days(
            candidate.get("config", {}), candidate.get("params", {})
        )
        reasons: List[str] = []
        if not bool(self.selection_constraints.get("enabled")):
            return {
                "passed": True,
                "reasons": ["selection_constraints_disabled"],
                "active_rebalance_count": active_rebalances,
                "exposure_ratio": exposure_ratio,
                "nonzero_return_days": nonzero_return_days,
                "max_lookback": max_lookback,
            }

        min_active = int(
            self.selection_constraints.get("min_is_active_rebalances") or 0
        )
        min_exposure = float(
            self.selection_constraints.get("min_is_exposure_ratio") or 0.0
        )
        min_nonzero = int(
            self.selection_constraints.get("min_is_nonzero_return_days") or 0
        )
        if perpetual and ((min_active > 0 and active_rebalances is None) or (min_exposure > 0 and exposure_ratio is None) or (min_nonzero > 0 and nonzero_return_days is None)):
            raise ValueError("perpetual validation lacks native viability evidence for selection constraints")
        max_fraction = float(
            self.selection_constraints.get("max_lookback_fraction_of_train") or 0.0
        )
        if min_active > 0 and active_rebalances < min_active:
            reasons.append(f"is_active_rebalances_below_{min_active}")
        if min_exposure > 0.0 and exposure_ratio < min_exposure:
            reasons.append(f"is_exposure_ratio_below_{min_exposure:g}")
        if min_nonzero > 0 and nonzero_return_days < min_nonzero:
            reasons.append(f"is_nonzero_return_days_below_{min_nonzero}")
        if (
            max_fraction > 0.0
            and train_size > 0
            and max_lookback / train_size > max_fraction
        ):
            reasons.append(f"lookback_fraction_above_{max_fraction:g}")
        return {
            "passed": not reasons,
            "reasons": reasons or ["meets_selection_constraints"],
            "active_rebalance_count": active_rebalances,
            "exposure_ratio": exposure_ratio,
            "nonzero_return_days": nonzero_return_days,
            "max_lookback": max_lookback,
        }

    def _windows(self) -> List[Dict[str, pd.Timestamp]]:
        close_index = pd.DatetimeIndex(
            pd.to_datetime(self._evaluation_session_labels, format="%Y-%m-%d")
        )
        windowing = (
            self.wfa_config.get("windowing", {})
            if isinstance(self.wfa_config.get("windowing"), dict)
            else {}
        )
        total = len(close_index)
        target_count = self._positive_int(
            windowing.get("target_window_count"), default=10
        )
        train_size_input = self._positive_int(windowing.get("train_size"), default=0)
        test_size_input = self._positive_int(windowing.get("test_size"), default=0)
        step_size_input = self._positive_int(windowing.get("step_size"), default=0)
        train_ratio = self._ratio_or_none(windowing.get("train_ratio"))
        test_ratio = self._ratio_or_none(windowing.get("test_ratio"))
        requested_mode = (
            str(
                windowing.get("size_mode")
                or windowing.get("window_size_mode")
                or windowing.get("sizing")
                or ""
            )
            .strip()
            .lower()
        )
        strategy_lookback = self._strategy_max_lookback_days(self.strategy_config)

        if requested_mode in {
            "fixed",
            "manual",
            "manual_size",
            "input",
            "number",
            "numbers",
        }:
            sizing_mode = (
                "manual_size"
                if train_size_input > 0 and test_size_input > 0
                else "manual_ratio"
            )
        elif requested_mode in {"ratio", "manual_ratio", "ratios"}:
            sizing_mode = "manual_ratio"
        elif requested_mode in {"auto", "adaptive"}:
            sizing_mode = "auto"
        elif train_size_input > 0 and test_size_input > 0:
            sizing_mode = "manual_size"
        elif train_ratio is not None and test_ratio is not None:
            sizing_mode = "manual_ratio"
        else:
            sizing_mode = "auto"

        auto_indicators: Dict[str, Any] = {
            "total_observations": total,
            "target_window_count": target_count,
            "train_ratio_hint": train_ratio if train_ratio is not None else 0.6,
            "test_ratio_hint": test_ratio if test_ratio is not None else 0.2,
            "strategy_max_lookback": strategy_lookback,
        }

        if (
            sizing_mode == "manual_size"
            and train_size_input > 0
            and test_size_input > 0
        ):
            train_size = train_size_input
            test_size = test_size_input
            step_size = step_size_input or test_size
            sizing_source = "input_numbers"
        elif (
            sizing_mode == "manual_ratio"
            and train_ratio is not None
            and test_ratio is not None
            and train_ratio + test_ratio <= 1.0
        ):
            train_size = max(1, int(round(total * train_ratio)))
            test_size = max(1, int(round(total * test_ratio)))
            step_size = step_size_input or test_size
            sizing_source = "input_ratios"
        else:
            sizing_mode = "auto"
            sizing_source = "auto"
            ratio_train = train_ratio if train_ratio is not None else 0.6
            ratio_test = test_ratio if test_ratio is not None else 0.2
            ratio_factor = max(ratio_train / max(ratio_test, 1e-9), 1.0)
            test_size = max(1, int(total // max(target_count + ratio_factor, 2.0)))
            train_size = max(test_size, int(round(test_size * ratio_factor)))
            projected_min = self._lookback_train_sessions(strategy_lookback * 2)
            min_train_size = max(test_size, projected_min) if projected_min is not None else None
            if min_train_size is not None and train_size < min_train_size and min_train_size + test_size <= total:
                train_size = min_train_size
            step_size = step_size_input or test_size
            auto_indicators["ratio_factor"] = ratio_factor
            auto_indicators["min_train_size"] = min_train_size
            auto_indicators["step_size_source"] = (
                "input" if step_size_input else "test_size"
            )

        if train_size + test_size > total and sizing_mode != "auto":
            raise ValueError(f"insufficient history for manual window: train_size={train_size}, test_size={test_size}, available={total}")
        if train_size + test_size > total and total >= 2:
            test_size = max(1, min(test_size, total // 4 or 1))
            train_size = max(1, total - test_size)
            step_size = min(step_size, test_size) if step_size > 0 else test_size

        windows: List[Dict[str, pd.Timestamp]] = []
        anchored = str(windowing.get("mode", "rolling")).strip().lower() == "anchored"
        start = 0
        while start + train_size + test_size <= len(close_index):
            train_start = pd.Timestamp(cast(Any, close_index[0 if anchored else start]))
            train_end = pd.Timestamp(cast(Any, close_index[start + train_size - 1]))
            test_start = pd.Timestamp(cast(Any, close_index[start + train_size]))
            test_end = pd.Timestamp(
                cast(Any, close_index[start + train_size + test_size - 1])
            )
            windows.append(
                {
                    "train_start": train_start,
                    "train_end": train_end,
                    "test_start": test_start,
                    "test_end": test_end,
                }
            )
            start += step_size
        calendar_points = self._calendar_return_required_month_ends(self.strategy_config)
        calendar_span = self._calendar_return_max_session_span(
            self._ordered_session_labels, self._ordered_session_labels[0],
            self._ordered_session_labels[-1], calendar_points,
        ) if calendar_points else None
        self._last_windowing_metadata = {
            "size_mode": sizing_mode,
            "sizing_source": sizing_source,
            "requested_size_mode": requested_mode or None,
            "effective_train_size": train_size,
            "effective_test_size": test_size,
            "effective_step_size": step_size,
            "target_window_count": target_count,
            "actual_window_count": len(windows),
            "total_observations": total,
            "requested_train_size": train_size_input or None,
            "requested_test_size": test_size_input or None,
            "requested_step_size": step_size_input or None,
            "requested_train_ratio": train_ratio,
            "requested_test_ratio": test_ratio,
            "strategy_max_lookback": strategy_lookback,
            "strategy_max_lookback_scope": "bar_heuristic_used_for_sizing",
            "calendar_max_lookback_sessions_for_gate": calendar_span,
            "auto_indicators": auto_indicators,
            "train_warmup_policy": "use_available_pre_window_history_and_report_completeness",
        }
        return windows

    @staticmethod
    def _control_frame(market_data: Dict[str, pd.DataFrame]) -> Optional[pd.DataFrame]:
        return market_data.get("timeline") if "timeline" in market_data else market_data.get("close")

    def _slice_market_data(
        self,
        start: pd.Timestamp,
        end: pd.Timestamp,
        *,
        warmup_sessions: int = 0,
    ) -> Dict[str, pd.DataFrame]:
        start_label = start.strftime("%Y-%m-%d")
        end_label = end.strftime("%Y-%m-%d")
        try:
            start_position = self._ordered_session_labels.index(start_label)
            end_position = self._ordered_session_labels.index(end_label)
        except ValueError as exc:
            raise ValueError(
                "WFA window is not present in the typed session timeline"
            ) from exc
        if start_position > end_position:
            raise ValueError("WFA window start must not be after window end")
        warmup_start = max(0, start_position - max(0, int(warmup_sessions)))
        included_labels = set(
            self._ordered_session_labels[warmup_start : end_position + 1]
        )
        row_mask = (
            self.execution_timeline["session_label"].astype(str).isin(included_labels)
        )
        sliced: Dict[str, pd.DataFrame] = {}
        for key, frame in self.market_data.items():
            if not frame.index.equals(self.execution_timeline.index):
                raise ValueError(
                    f"WFA market-data field {key} does not align with execution timeline"
                )
            sliced[key] = frame.loc[row_mask.to_numpy()].copy()
        return sliced

    @staticmethod
    def _validated_ordered_session_labels(values: pd.Series) -> List[str]:
        labels = values.astype(str).tolist()
        if not labels:
            raise ValueError("WFA execution timeline has no session labels")
        ordered: List[str] = []
        previous = ""
        for label in labels:
            try:
                canonical = pd.Timestamp(label).strftime("%Y-%m-%d") == label
            except (TypeError, ValueError):
                canonical = False
            if not canonical or (previous and label < previous):
                raise ValueError(
                    "WFA execution timeline requires ordered canonical session labels"
                )
            if not ordered or ordered[-1] != label:
                ordered.append(label)
            previous = label
        return ordered

    def _evaluation_session_count(self, start: pd.Timestamp, end: pd.Timestamp) -> int:
        start_label = start.strftime("%Y-%m-%d")
        end_label = end.strftime("%Y-%m-%d")
        return sum(
            start_label <= label <= end_label
            for label in self._evaluation_session_labels
        )

    def _decision_counts_for_sessions(self, labels: List[str]) -> List[int]:
        decision = self._bound_decision_stream()
        spec = decision.get('bar_spec') or {}
        if spec.get('unit') not in {'minute', 'hour'}:
            return [1] * len(labels)
        source = decision.get('source') or {}
        binding = self.strategy_config['data']['stream_binding']
        if source.get('kind') == 'external' and decision.get('stream_id') != binding.get('execution_stream_id'):
            raise ValueError('WFA external intraday decision stream lacks execution timeline')
        counts = self.execution_timeline['session_label'].astype(str).value_counts(sort=False)
        return [self._derived_intraday_bar_count(int(counts.get(label, 0)), decision_bar_spec=spec, decision_source=source) for label in labels]

    def _evaluation_decision_bar_count(self, start: pd.Timestamp, end: pd.Timestamp) -> int:
        start_label, end_label = start.strftime('%Y-%m-%d'), end.strftime('%Y-%m-%d')
        labels = [label for label in self._evaluation_session_labels if start_label <= label <= end_label]
        return sum(self._decision_counts_for_sessions(labels))

    def _lookback_train_sessions(self, required_bars: int) -> Optional[int]:
        if required_bars <= 0:
            return 0
        decision = self._bound_decision_stream()
        spec = decision.get('bar_spec') or {}
        if spec.get('unit') not in {'minute', 'hour'}:
            return required_bars
        total = 0
        for index, count in enumerate(self._decision_counts_for_sessions(self._evaluation_session_labels), start=1):
            total += count
            if total >= required_bars:
                return index
        return None

    def _required_warmup_sessions(
        self, evaluation_start: pd.Timestamp
    ) -> Dict[str, Any]:
        lookback = self._strategy_max_lookback_days(self.strategy_config)
        start_label = evaluation_start.strftime("%Y-%m-%d")
        try:
            start_position = self._ordered_session_labels.index(start_label)
        except ValueError as exc:
            raise ValueError(
                "WFA evaluation start is not a typed session label"
            ) from exc
        decision_stream = self._bound_decision_stream()
        source_value = decision_stream.get("source")
        source: Dict[str, Any] = source_value if isinstance(source_value, dict) else {}
        bar_spec_value = decision_stream.get("bar_spec")
        bar_spec: Dict[str, Any] = (
            bar_spec_value if isinstance(bar_spec_value, dict) else {}
        )
        unit = str(bar_spec.get("unit") or "")
        step = max(1, int(bar_spec.get("step") or 1))
        if lookback <= 0:
            required = 0
            available_units = 0
            method = "no_lookback"
        elif str(source.get("kind") or "") == "external" and unit not in {"minute", "hour"}:
            required = min(lookback, start_position)
            available_units = start_position
            method = "external_stream_rows"
        elif unit in {"week", "month"}:
            start = pd.Timestamp(start_label)
            threshold = (
                start - pd.DateOffset(weeks=step * lookback)
                if unit == "week"
                else start - pd.DateOffset(months=step * lookback)
            )
            earlier = [
                pd.Timestamp(label)
                for label in self._ordered_session_labels[:start_position]
                if pd.Timestamp(label) >= threshold
            ]
            required = len(earlier)
            available_units = self._calendar_period_count(
                self._ordered_session_labels[:start_position],
                unit=unit,
                step=step,
            )
            method = f"calendar_{unit}_span"
        elif unit in {"day", "session"}:
            required = min(lookback, start_position)
            available_units = start_position
            method = "derived_session_bars"
        else:
            required = 0
            available_units = 0
            earlier = self._ordered_session_labels[:start_position]
            for count in reversed(self._decision_counts_for_sessions(earlier)):
                required += 1
                available_units += count
                if available_units >= lookback:
                    break
            method = "typed_intraday_bar_capacity"
        complete = available_units >= lookback
        # Calendar-return lags count completed month-end observations, not
        # daily bars. Include the anchor as well as start_lag prior month ends.
        calendar_lag = self._calendar_return_required_month_ends(self.strategy_config)
        available_month_ends = 0
        if calendar_lag:
            labels = self._ordered_session_labels
            month_ends = [i for i in range(start_position)
                          if labels[i][:7] < start_label[:7]
                          and i + 1 < len(labels) and labels[i][:7] != labels[i + 1][:7]]
            available_month_ends = len(month_ends)
            calendar_start = month_ends[-calendar_lag] if available_month_ends >= calendar_lag else 0
            required = max(required, start_position - calendar_start)
            complete = complete and available_month_ends >= calendar_lag
            method = f"{method}+calendar_month_end"
        capability = ((self.strategy_config.get("simulation") or {}).get("cash_quantity_capability") or {})
        prior_bar_required = (capability.get("capacity_policy") or {}).get("kind") == "prior_completed_bar"
        if prior_bar_required:
            required = max(required, min(1, start_position))
            complete = complete and start_position >= 1
            method = f"{method}+prior_completed_bar"
        return {
            "schema_version": "wfa_warmup_projection.v1",
            "evaluation_start_session": start_label,
            "decision_stream_id": str(decision_stream.get("stream_id") or ""),
            "decision_bar_spec": copy.deepcopy(bar_spec),
            "strategy_max_lookback_bars": lookback,
            "projection_method": method,
            "required_execution_sessions": required,
            "available_decision_bars_or_periods": available_units,
            "required_completed_month_ends": calendar_lag,
            "available_completed_month_ends": available_month_ends,
            "prior_completed_bar_required": prior_bar_required,
            "complete": complete,
        }

    @staticmethod
    def _calendar_return_max_session_span(labels: List[str], start: str, end: str, points: int) -> Optional[int]:
        month_ends = [i for i in range(len(labels) - 1)
                      if start <= labels[i] <= end and labels[i][:7] != labels[i + 1][:7]]
        if points <= 0 or len(month_ends) < points:
            return None
        return max(month_ends[i] - month_ends[i - points + 1]
                   for i in range(points - 1, len(month_ends)))

    @staticmethod
    def _calendar_return_required_month_ends(config: Dict[str, Any], params: Optional[Dict[str, Any]] = None) -> int:
        calendar_lag = 0
        domains = config.get("parameter_domains") or {}
        for field in config.get("computed_fields") or []:
            if not isinstance(field, dict) or field.get("op") != "indicator.calendar_return" or field.get("sampling") != "month_end":
                continue
            lag = field.get("start_lag")
            if isinstance(lag, dict) and set(lag) == {"param_ref"}:
                spec = (params or {}).get(lag["param_ref"], domains.get(lag["param_ref"]))
                if isinstance(spec, dict) and isinstance(spec.get("values"), list):
                    lag = max(spec["values"])
                elif isinstance(spec, dict) and spec.get("type") == "range":
                    start = spec.get("start")
                    end = spec.get("end")
                    if (
                        isinstance(start, bool)
                        or isinstance(end, bool)
                        or not isinstance(start, int)
                        or not isinstance(end, int)
                    ):
                        raise ValueError(
                            "calendar-return start_lag range start and end must be integers"
                        )
                    lag = max(start, end)
                elif isinstance(spec, list) and spec:
                    lag = max(spec)
                elif isinstance(spec, int) and not isinstance(spec, bool):
                    lag = spec
                else:
                    raise ValueError("calendar-return start_lag parameter domain is unavailable")
            if isinstance(lag, bool) or not isinstance(lag, int) or lag < 0:
                raise ValueError("calendar-return start_lag must be a nonnegative integer")
            calendar_lag = max(calendar_lag, lag + 1)
        return calendar_lag

    def _bound_decision_stream(self) -> Dict[str, Any]:
        data_value = self.strategy_config.get("data")
        data: Dict[str, Any] = data_value if isinstance(data_value, dict) else {}
        bar_time_value = data.get("bar_time")
        bar_time: Dict[str, Any] = (
            bar_time_value if isinstance(bar_time_value, dict) else {}
        )
        streams = bar_time.get("streams")
        binding_value = data.get("stream_binding")
        binding: Dict[str, Any] = (
            binding_value if isinstance(binding_value, dict) else {}
        )
        decision_id = str(binding.get("decision_stream_id") or "")
        for stream in streams if isinstance(streams, list) else []:
            if isinstance(stream, dict) and stream.get("stream_id") == decision_id:
                return stream
        raise ValueError("WFA typed decision stream is missing")

    def _derived_intraday_bar_count(
        self,
        execution_rows: int,
        *,
        decision_bar_spec: Dict[str, Any],
        decision_source: Dict[str, Any],
    ) -> int:
        execution_stream = self.market_data_bundle.read_manifest()["execution_stream"]
        execution_spec = execution_stream["bar_spec"]
        duration = {"minute": 1, "hour": 60}
        execution_minutes = duration.get(str(execution_spec.get("unit") or ""))
        decision_minutes = duration.get(str(decision_bar_spec.get("unit") or ""))
        if not execution_minutes or not decision_minutes:
            raise ValueError("WFA intraday warmup requires typed minute/hour BarSpec")
        source_minutes = (
            execution_rows * execution_minutes * int(execution_spec.get("step") or 1)
        )
        target_minutes = decision_minutes * int(decision_bar_spec.get("step") or 1)
        complete, remainder = divmod(source_minutes, target_minutes)
        if remainder and decision_source.get("partial_final_bar_policy") == "emit":
            complete += 1
        return int(complete)

    @staticmethod
    def _calendar_period_count(labels: List[str], *, unit: str, step: int) -> int:
        if not labels:
            return 0
        periods = {
            (
                pd.Timestamp(label).to_period("W").ordinal // step
                if unit == "week"
                else pd.Timestamp(label).to_period("M").ordinal // step
            )
            for label in labels
        }
        return len(periods)

    def _select_candidate(
        self, train_results: List[Dict[str, Any]], objective: str
    ) -> Dict[str, Any]:
        metric_key = self._objective_metric_key(objective)
        selection_pool, pool_metadata = self._candidate_selection_pool(train_results)
        if not selection_pool:
            raise _NoSelectionOutcome("no_eligible_candidates")
        selection_pool = [
            item
            for item in selection_pool
            if self._finite_float(item.get("metrics", {}).get(metric_key)) is not None
        ]
        if not selection_pool:
            raise _NoSelectionOutcome("no_rankable_candidates")
        pool_metadata["rankable_count"] = len(selection_pool)
        ranked = sorted(
            selection_pool,
            key=lambda item: float(item["metrics"][metric_key]),
            reverse=True,
        )
        selected = dict(ranked[0])
        selected["selection_pool_metadata"] = pool_metadata
        return selected

    def _selected_row(
        self,
        *,
        window_id: int,
        window: Dict[str, pd.Timestamp],
        objective: str,
        selected: Dict[str, Any],
        test_result: Any,
        oos_metrics: Dict[str, float],
        candidate_count: int,
        total_candidate_count: int,
        candidate_budget_metadata: Dict[str, Any],
        workflow: str,
    ) -> Dict[str, Any]:
        train_metrics = selected["metrics"]
        params = selected["candidate"]["params"]
        viability = self._required_viability(selected)
        pool_metadata = (
            selected.get("selection_pool_metadata", {})
            if isinstance(selected.get("selection_pool_metadata"), dict)
            else {}
        )
        semantic_combo = self._semantic_combo(params)
        objective_label = self._objective_label(objective)
        candidate_budget_applied = bool(
            candidate_budget_metadata.get("candidate_budget_applied", False)
        )
        acceptance = self._acceptance(
            objective=objective,
            train_metrics=train_metrics,
            oos_metrics=oos_metrics,
        )
        if selected.get("fixed_policy"):
            missing_stats = any(viability.get(key) is None for key in ("active_rebalance_count", "exposure_ratio", "nonzero_return_days"))
            if not viability["passed"] or missing_stats:
                acceptance["accepted"] = False
                acceptance["review_status"] = "Review"
                acceptance["reasons"].append("fixed policy viability is unavailable" if missing_stats else "fixed policy did not meet selection constraints")
        train_risk_gate_summary = self._risk_gate_summary(selected.get("train_result"))
        oos_risk_gate_summary = self._risk_gate_summary(test_result)
        portfolio_snapshot = self._portfolio_snapshot(test_result)
        native_summary = portfolio_snapshot.get("native_summary") or {}
        trade_summary = native_summary.get("trade_summary") or portfolio_snapshot.get("native_trade_summary") or {}
        native_trades = trade_summary if trade_summary.get("available") is True else {}
        return {
            "window_id": window_id,
            "objective": objective,
            "semantic_combo": semantic_combo,
            "params_json": json.dumps(params, sort_keys=True, ensure_ascii=True),
            "train_start": window["train_start"],
            "train_end": window["train_end"],
            "test_start": window["test_start"],
            "test_end": window["test_end"],
            "is_sharpe": train_metrics.get("sharpe"),
            "is_calmar": train_metrics.get("calmar"),
            "is_total_return": train_metrics.get("total_return"),
            "oos_sharpe": oos_metrics.get("sharpe"),
            "oos_calmar": oos_metrics.get("calmar"),
            "oos_total_return": oos_metrics.get("total_return"),
            "oos_max_drawdown": oos_metrics.get("max_drawdown"),
            "oos_closed_trade_count": native_trades.get("completed_count"),
            "oos_winning_trade_count": native_trades.get("winning_count"),
            "oos_win_rate": native_trades.get("completed_cycle_win_rate"),
            "oos_profit_factor": native_trades.get("profit_factor"),
            "oos_is_ratio": acceptance["oos_is_ratio"],
            "selection_source": "fixed_policy" if selected.get("fixed_policy") else "unified_portfolio_wfa",
            "selection_rank": None if selected.get("fixed_policy") else 1,
            "selection_metric": None if selected.get("fixed_policy") else objective,
            "selection_evidence": "configured fixed policy; no ranking" if selected.get("fixed_policy") else self._selection_evidence(
                objective_label=objective_label,
                candidate_count=candidate_count,
                total_candidate_count=total_candidate_count,
                candidate_budget_applied=candidate_budget_applied,
                selection_pool_count=pool_metadata.get("pool_count"),
                selection_constraints_applied=pool_metadata.get("constraints_applied"),
            ),
            "candidate_count": candidate_count,
            "total_candidate_count": total_candidate_count,
            "candidate_budget_applied": candidate_budget_applied,
            "candidate_budget": candidate_budget_metadata.get("candidate_budget"),
            "candidate_budget_policy": candidate_budget_metadata.get(
                "candidate_budget_policy"
            ),
            "candidate_budget_method": candidate_budget_metadata.get(
                "candidate_budget_method"
            ),
            "candidate_budget_seed": candidate_budget_metadata.get(
                "candidate_budget_seed"
            ),
            "selection_pool_count": pool_metadata.get("pool_count"),
            "rankable_count": pool_metadata.get("rankable_count"),
            "selection_pool_total_count": pool_metadata.get("total_count"),
            "selection_constraints_applied": pool_metadata.get(
                "constraints_applied", False
            ),
            "candidate_viability_pass": viability["passed"],
            "candidate_viability_reasons": "; ".join(viability["reasons"]),
            "is_active_rebalance_count": viability["active_rebalance_count"],
            "is_exposure_ratio": viability["exposure_ratio"],
            "is_nonzero_return_days": viability["nonzero_return_days"],
            "candidate_max_lookback": viability["max_lookback"],
            "oos_portfolio_json": json.dumps(
                portfolio_snapshot, sort_keys=True, ensure_ascii=True
            ),
            "is_risk_gate_event_count": train_risk_gate_summary["event_count"],
            "oos_risk_gate_event_count": oos_risk_gate_summary["event_count"],
            "oos_risk_gate_summary_json": json.dumps(
                oos_risk_gate_summary,
                sort_keys=True,
                ensure_ascii=True,
            ),
            "accepted": acceptance["accepted"],
            "review_status": acceptance["review_status"],
            "acceptance_reasons": "; ".join(acceptance["reasons"]),
            "wfa_row_type": "selected_optimum",
            "workflow": workflow,
        }

    @staticmethod
    def _selection_evidence(
        *,
        objective_label: str,
        candidate_count: int,
        total_candidate_count: int,
        candidate_budget_applied: bool,
        selection_pool_count: Any = None,
        selection_constraints_applied: Any = None,
    ) -> str:
        pool_count = UnifiedPortfolioWFARunner._positive_int(
            selection_pool_count, default=0
        )
        if (
            bool(selection_constraints_applied)
            and pool_count > 0
            and pool_count < candidate_count
        ):
            base = f"rank=1 by IS {objective_label} among {pool_count}/{candidate_count} viable candidates"
            if candidate_budget_applied:
                return f"{base} from sampled {candidate_count}/{total_candidate_count} candidates"
            return base
        if candidate_budget_applied:
            return (
                f"rank=1 by IS {objective_label} "
                f"among sampled {candidate_count}/{total_candidate_count} candidates"
            )
        return f"rank=1 by IS {objective_label}"

    @classmethod
    def _native_perpetual_viability(cls, summary: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        if not isinstance(summary, dict):
            raise ValueError('native perpetual viability summary invalid')
        marker_present = 'valuation_boundary_contract' in summary
        value_present = 'wfa_viability' in summary
        if not marker_present and not value_present:
            return None
        if summary.get('valuation_boundary_contract') != 'source_cut_before_later_open.v1' or not isinstance(summary.get('wfa_viability'), dict):
            raise ValueError('native perpetual viability marker or evidence invalid')
        value = summary['wfa_viability']
        if (value.get('schema_version') != 'perpetual_wfa_viability.v1'
            or value.get('activity_semantics') != 'distinct_scored_sessions_with_executed_fills'
            or value.get('exposure_semantics') != 'session_close_position_or_executed_fill'
            or value.get('returns_semantics') != 'native_session_close_returns_excluding_first_anchor'):
            raise ValueError('native perpetual viability schema or semantics invalid')
        keys = ('active_executed_session_count', 'exposed_session_count', 'scored_session_count', 'nonzero_return_days')
        values = [value.get(key) for key in keys]
        if any(isinstance(v, bool) or not isinstance(v, int) or v < 0 for v in values):
            raise ValueError('native perpetual viability counts invalid')
        active, exposed, scored, nonzero = values
        raw_ratio = value.get('exposure_ratio')
        ratio = cls._finite_float(raw_ratio) if isinstance(raw_ratio, (int, float)) and not isinstance(raw_ratio, bool) else None
        if not scored or active > exposed or exposed > scored or nonzero > scored or ratio is None or abs(ratio - exposed / scored) > 1e-12:
            raise ValueError('native perpetual viability ratio or counts invalid')
        return value

    def _portfolio_snapshot(self, result: Any) -> Dict[str, Any]:
        if getattr(result, "account_model", None) == "cash_spot":
            ledger = result.cash_child.get("cash_ledger_result")
            trade_summary = ledger.get("trade_summary") if isinstance(ledger, dict) else getattr(ledger, "trade_summary", None)
            return {"account_model":"cash_spot", "accounting_backend":"rust_cash_ledger_v230",
                    "native_performance":copy.deepcopy(result.cash_child["cash_performance"]),
                    "native_trade_summary":copy.deepcopy(trade_summary),
                    "artifact_paths":list(result.cash_child.get("exported_files") or [])}
        if getattr(result, "account_model", None) == "usdt_perpetual":
            summary = copy.deepcopy(result.native_summary if getattr(result, 'result_materialization', None) == 'summary_only' else result.native_result['summary'])
            viability = self._native_perpetual_viability(summary)
            active = viability['active_executed_session_count'] if viability is not None else None
            exposure = viability['exposure_ratio'] if viability is not None else None
            nonzero = viability['nonzero_return_days'] if viability is not None else None
            if getattr(result, 'result_materialization', None) == 'summary_only':
                return {"account_model":"usdt_perpetual", "accounting_backend":"rust_perpetual_account",
                    "native_summary":summary, "fill_count":summary['actual_fills'], "artifact_paths":None,
                    "allocation":None, "contribution":None, "active_rebalance_count":active,
                    "exposure_ratio":exposure, "nonzero_return_days":nonzero, "is_curve_available":False,
                    "unavailable_reason":"Summary retains native metrics and counts; IS curve and tables were not saved"}
            return {"account_model":"usdt_perpetual", "accounting_backend":"rust_perpetual_account",
                    "native_summary":summary,
                    "artifact_paths":dict(result.artifact_paths), "fill_count":len(result.fills),
                    "allocation":None, "contribution":None, "active_rebalance_count":active,
                    "exposure_ratio":exposure, "nonzero_return_days":nonzero,
                    "unavailable_reason":"allocation and contribution are not provided by the native perpetual contract"}
        equity_curve = getattr(result, "equity_curve", pd.DataFrame())
        rebalance_audit = getattr(result, "rebalance_audit", pd.DataFrame())
        risk_gate_summary = self._risk_gate_summary(result)
        equity_curve = self._validated_equity_contract(equity_curve)

        weight_cols = [
            str(col) for col in equity_curve.columns if str(col).startswith("Weight_")
        ]
        contribution_cols = [
            str(col)
            for col in equity_curve.columns
            if str(col).startswith("Contribution_")
        ]
        allocation: List[Dict[str, Any]] = []
        for col in weight_cols:
            asset = col.removeprefix("Weight_")
            weights = equity_curve[col]
            last_weight = float(weights.iloc[-1])
            avg_weight = float(weights.mean())
            active_days = int((weights.abs() > 1e-12).sum())
            if active_days or abs(last_weight) > 1e-12 or abs(avg_weight) > 1e-12:
                allocation.append(
                    {
                        "asset": asset,
                        "avg_weight": self._finite_float(avg_weight),
                        "last_weight": self._finite_float(last_weight),
                        "active_days": active_days,
                    }
                )

        contribution: List[Dict[str, Any]] = []
        for col in contribution_cols:
            asset = col.removeprefix("Contribution_")
            values = equity_curve[col]
            total = float(values.sum())
            avg_weight = next(
                (item["avg_weight"] for item in allocation if item["asset"] == asset),
                0.0,
            )
            if abs(total) > 1e-12 or (
                avg_weight is not None and abs(float(avg_weight)) > 1e-12
            ):
                contribution.append(
                    {
                        "asset": asset,
                        "return_contribution": self._finite_float(total),
                        "avg_weight": self._finite_float(avg_weight),
                    }
                )

        turnover = equity_curve["Turnover"]
        trade_cost = equity_curve["Trade_cost"]
        gross_exposure = equity_curve["Gross_exposure"]
        selected_count = equity_curve["Selected_count"]
        equity_values = equity_curve["Equity_value"]
        start_equity = float(equity_values.iloc[0])
        total_trade_cost = float(trade_cost.sum())
        active_turnover = turnover[turnover.abs() > 1e-12]
        allocation.sort(key=lambda item: abs(float(item["avg_weight"])), reverse=True)
        contribution.sort(
            key=lambda item: abs(float(item["return_contribution"])),
            reverse=True,
        )
        return {
            "asset_count": len(weight_cols),
            "allocation": allocation,
            "contribution": contribution,
            "active_rebalance_count": int((turnover.abs() > 1e-12).sum()),
            "checkpoint_count": int(len(rebalance_audit))
            if isinstance(rebalance_audit, pd.DataFrame)
            else 0,
            "avg_exposure": self._finite_float(float(gross_exposure.mean())),
            "avg_holdings": self._finite_float(float(selected_count.mean())),
            "avg_turnover": self._finite_float(float(active_turnover.mean()))
            if not active_turnover.empty
            else 0.0,
            "total_turnover": self._finite_float(float(turnover.abs().sum()))
            if not turnover.empty
            else 0.0,
            "total_trade_cost": self._finite_float(total_trade_cost),
            "cost_drag": self._finite_float(total_trade_cost / start_equity)
            if start_equity
            else None,
            "risk_gate_event_count": risk_gate_summary["event_count"],
            "risk_gate_summary": risk_gate_summary,
        }

    @staticmethod
    def _validated_equity_contract(equity_curve: pd.DataFrame) -> pd.DataFrame:
        if not isinstance(equity_curve, pd.DataFrame) or equity_curve.empty:
            raise ValueError("WFA requires a non-empty canonical equity_curve")
        required = {
            "Session_label",
            "Equity_value",
            "Portfolio_return",
            "Turnover",
            "Trade_cost",
            "Gross_exposure",
            "Selected_count",
        }
        missing = sorted(required - set(equity_curve.columns))
        if missing:
            raise ValueError(
                "WFA equity_curve is missing required columns: " + ", ".join(missing)
            )

        weight_assets = {
            str(column).removeprefix("Weight_")
            for column in equity_curve.columns
            if str(column).startswith("Weight_")
        }
        contribution_assets = {
            str(column).removeprefix("Contribution_")
            for column in equity_curve.columns
            if str(column).startswith("Contribution_")
        }
        if not weight_assets:
            raise ValueError("WFA equity_curve requires Weight_<asset> columns")
        if weight_assets != contribution_assets:
            missing_contributions = sorted(weight_assets - contribution_assets)
            missing_weights = sorted(contribution_assets - weight_assets)
            details = []
            if missing_contributions:
                details.append(
                    "missing Contribution columns for "
                    + ", ".join(missing_contributions)
                )
            if missing_weights:
                details.append(
                    "missing Weight columns for " + ", ".join(missing_weights)
                )
            raise ValueError(
                "WFA equity_curve asset columns disagree: " + "; ".join(details)
            )

        validated = equity_curve.copy()
        numeric_columns = sorted(
            (required - {"Session_label"})
            | {f"Weight_{asset}" for asset in weight_assets}
            | {f"Contribution_{asset}" for asset in contribution_assets}
        )
        for column in numeric_columns:
            values = pd.to_numeric(validated[column], errors="coerce")
            if values.isna().any() or not np.isfinite(values.to_numpy()).all():
                raise ValueError(
                    f"WFA equity_curve contains invalid numeric values in {column}"
                )
            validated[column] = values.astype(float)
        if (validated["Equity_value"] <= 0.0).any():
            raise ValueError("WFA equity_curve contains non-positive Equity_value")
        session_labels = validated["Session_label"].astype(str)
        if session_labels.str.fullmatch(r"\d{4}-\d{2}-\d{2}").ne(True).any():
            raise ValueError("WFA equity_curve contains invalid Session_label")
        if session_labels.tolist() != sorted(session_labels.tolist()):
            raise ValueError("WFA equity_curve Session_label values are not ordered")
        validated["Session_label"] = session_labels
        return validated

    @staticmethod
    def _finite_float(value: Any) -> Optional[float]:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        return parsed if np.isfinite(parsed) else None

    @staticmethod
    def _risk_gate_summary(result: Any) -> Dict[str, Any]:
        if result is None:
            return {
                "schema_version": "risk_gate_summary.v1",
                "event_count": 0,
                "gates_triggered": [],
            }
        if getattr(result, "account_model", None) == "cash_spot":
            return {"schema_version":"risk_gate_summary.v1", "account_model":"cash_spot",
                    "event_count":None, "gates_triggered":None,
                    "unavailable_reason":"native cash output does not declare legacy risk-gate statistics"}
        if getattr(result, "account_model", None) == "usdt_perpetual":
            return {"schema_version":"risk_gate_summary.v1", "account_model":"usdt_perpetual",
                    "event_count":None, "gates_triggered":None,
                    "unavailable_reason":"native perpetual output does not declare legacy risk-gate statistics"}
        validation_report = getattr(result, "validation_report", {})
        if isinstance(validation_report, dict):
            summary = validation_report.get("risk_gate_summary")
            if isinstance(summary, dict):
                required = {"schema_version", "event_count", "gates_triggered"}
                missing = sorted(required - set(summary))
                if missing:
                    raise ValueError(
                        "WFA risk_gate_summary is missing required fields: "
                        + ", ".join(missing)
                    )
                event_count = summary["event_count"]
                if (
                    isinstance(event_count, bool)
                    or not isinstance(event_count, int)
                    or event_count < 0
                ):
                    raise ValueError(
                        "WFA risk_gate_summary event_count must be a non-negative integer"
                    )
                if not isinstance(summary["gates_triggered"], list):
                    raise ValueError(
                        "WFA risk_gate_summary gates_triggered must be a list"
                    )
                return UnifiedPortfolioWFARunner._json_safe(summary)
        events = getattr(result, "risk_gate_events", pd.DataFrame())
        event_count = int(len(events)) if isinstance(events, pd.DataFrame) else 0
        return {
            "schema_version": "risk_gate_summary.v1",
            "event_count": event_count,
            "gates_triggered": [],
        }

    @staticmethod
    def _json_safe(value: Any) -> Any:
        if isinstance(value, dict):
            return {
                str(key): UnifiedPortfolioWFARunner._json_safe(item)
                for key, item in value.items()
            }
        if isinstance(value, (list, tuple)):
            return [UnifiedPortfolioWFARunner._json_safe(item) for item in value]
        if isinstance(value, pd.Timestamp):
            return value.isoformat()
        if isinstance(value, np.generic):
            return value.item()
        if isinstance(value, float):
            return value if np.isfinite(value) else None
        return value

    def _candidate_row(
        self,
        *,
        window_id: int,
        window: Dict[str, pd.Timestamp],
        candidate: Dict[str, Any],
        metrics: Dict[str, float],
        viability: Dict[str, Any],
        train_backend: str = "",
    ) -> Dict[str, Any]:
        params = candidate["params"]
        checked_viability = self._required_viability({"viability": viability})
        return {
            "window_id": window_id,
            "semantic_combo": self._semantic_combo(params),
            "params_json": json.dumps(params, sort_keys=True, ensure_ascii=True),
            "train_start": window["train_start"],
            "train_end": window["train_end"],
            "is_sharpe": metrics.get("sharpe"),
            "is_calmar": metrics.get("calmar"),
            "is_total_return": metrics.get("total_return"),
            "candidate_viability_pass": checked_viability["passed"],
            "candidate_viability_reasons": "; ".join(checked_viability["reasons"]),
            "is_active_rebalance_count": checked_viability["active_rebalance_count"],
            "is_exposure_ratio": checked_viability["exposure_ratio"],
            "is_nonzero_return_days": checked_viability["nonzero_return_days"],
            "candidate_max_lookback": checked_viability["max_lookback"],
            "train_backend": train_backend,
            "wfa_row_type": "candidate_diagnostic",
        }

    def _metrics(
        self,
        equity_curve: pd.DataFrame,
        *,
        evaluation_start: pd.Timestamp,
        evaluation_end: pd.Timestamp,
        candidate_id: str,
        native_result: Any = None,
    ) -> Dict[str, Optional[float]]:
        if native_result is not None:
            request = native_result.native_request
            window = request["workflow"]["window"]
            if (native_result.strategy_id != candidate_id or window["start"] != evaluation_start.strftime("%Y-%m-%d")
                    or window["end"] != evaluation_end.strftime("%Y-%m-%d")):
                raise ValueError("native perpetual metrics identity/scoring window mismatch")
            row = native_result.native_result["summary"]["performance"]
            annualization = {"account_model":"usdt_perpetual", "periods_per_year":row["periods_per_year"],
                             "risk_free_rate_annual":row["risk_free_rate_annual"], "valuation_projection":row["valuation_projection"]}
            if self._metrics_annualization and self._metrics_annualization != annualization:
                raise ValueError("native perpetual annualization changed within one run")
            self._metrics_annualization = annualization
            return self._native_perpetual_metrics(row, {"total_return":"Total_return", "sharpe":"Sharpe", "calmar":"Calmar", "max_drawdown":"Max_drawdown"})
        if equity_curve.empty or "Equity_value" not in equity_curve.columns:
            raise ValueError("WFA metrics require a non-empty canonical equity curve")
        from metricstracker.RustMetrics_metricstracker import compute_metrics_for_frame

        validated = self._validated_equity_contract(equity_curve)
        labels = validated["Session_label"].astype(str)
        start_label = evaluation_start.strftime("%Y-%m-%d")
        end_label = evaluation_end.strftime("%Y-%m-%d")
        evaluation = validated.loc[
            (labels >= start_label) & (labels <= end_label)
        ].copy()
        if evaluation.empty:
            raise ValueError("WFA evaluation window has no canonical equity rows")
        row = compute_metrics_for_frame(
            evaluation,
            time_unit=int(self.metric_config["time_unit"]),
            risk_free_rate=float(self.metric_config["risk_free_rate"]),
            backtest_id=validate_canonical_candidate_id(candidate_id),
        )
        annualization = row.get("Annualization")
        if not isinstance(annualization, dict):
            raise ValueError("WFA Rust metrics did not return annualization evidence")
        if self._metrics_annualization and self._metrics_annualization != annualization:
            raise ValueError(
                "WFA Rust metrics annualization contract changed within one run"
            )
        self._metrics_annualization = copy.deepcopy(annualization)

        def required_finite(metric_name: str) -> float:
            parsed = UnifiedPortfolioWFARunner._finite_float(row.get(metric_name))
            if parsed is None:
                raise ValueError(f"WFA metric is missing or non-finite: {metric_name}")
            return float(parsed)

        return {
            "total_return": required_finite("Total_return"),
            "sharpe": UnifiedPortfolioWFARunner._finite_float(row.get("Sharpe")),
            "calmar": UnifiedPortfolioWFARunner._finite_float(row.get("Calmar")),
            "max_drawdown": required_finite("Max_drawdown"),
        }

    def _objectives(self) -> List[str]:
        from validation_workflow.UnifiedWFAConfig_validation_workflow import validate_unified_wfa_config
        return validate_unified_wfa_config(self.wfa_config)

    def _effective_acceptance_config(self):
        configured = self.wfa_config.get("acceptance")
        configured = configured if isinstance(configured, dict) else {}
        result = {"min_oos_is_ratio": configured.get("min_oos_is_ratio", 0.7)}
        if "sharpe" in self.objectives:
            result["min_oos_sharpe"] = configured.get("min_oos_sharpe", 0.0)
        if "calmar" in self.objectives:
            result["min_oos_calmar"] = configured.get("min_oos_calmar", 0.0)
        if "total_return" in self.objectives:
            result["require_positive_oos"] = self._bool_config(configured.get("require_positive_oos"), default=True)
        return result

    def _acceptance(
        self,
        *,
        objective: str,
        train_metrics: Dict[str, float],
        oos_metrics: Dict[str, float],
    ) -> Dict[str, Any]:
        acceptance_cfg = (
            self.wfa_config.get("acceptance", {})
            if isinstance(self.wfa_config.get("acceptance"), dict)
            else {}
        )
        metric_key = self._objective_metric_key(objective)
        is_value = (self._finite_float(train_metrics.get(metric_key))
                    if self.workflow_id == "rolling_validation"
                    else self._required_metric(train_metrics, metric_key, context="in-sample"))
        oos_value = self._finite_float(oos_metrics.get(metric_key))
        ratio = np.nan
        if oos_value is not None and is_value is not None and is_value > 0.0 and oos_value > 0.0:
            ratio = oos_value / is_value

        reasons: List[str] = []
        accepted = True
        if is_value is None:
            accepted = False
            reasons.append(f"IS {self._objective_label(objective)} is unavailable")
        if oos_value is None:
            accepted = False
            reasons.append(f"OOS {self._objective_label(objective)} is unavailable")
        if metric_key == "sharpe":
            min_oos = float(acceptance_cfg.get("min_oos_sharpe", 0.0))
            if oos_value is not None and oos_value <= min_oos:
                accepted = False
                reasons.append(f"OOS Sharpe <= {min_oos:g}")
        elif metric_key == "calmar":
            min_oos = float(acceptance_cfg.get("min_oos_calmar", 0.0))
            if oos_value is not None and oos_value <= min_oos:
                accepted = False
                reasons.append(f"OOS Calmar <= {min_oos:g}")
        elif (
            oos_value is not None
            and self._bool_config(
                acceptance_cfg.get("require_positive_oos"),
                default=True,
            )
            and oos_value <= 0.0
        ):
            accepted = False
            reasons.append("OOS metric <= 0")

        min_ratio = float(acceptance_cfg.get("min_oos_is_ratio", 0.7))
        if (
            oos_value is not None
            and is_value is not None
            and is_value > 0.0
            and oos_value > 0.0
            and ratio < min_ratio
        ):
            accepted = False
            reasons.append(f"OOS/IS ratio < {min_ratio:g}")
        elif oos_value is None or is_value is None or not (is_value > 0.0 and oos_value > 0.0):
            reasons.append("OOS/IS ratio diagnostic only")

        return {
            "accepted": bool(accepted),
            "review_status": "Pass" if accepted else "Review",
            "oos_is_ratio": float(ratio) if pd.notna(ratio) else np.nan,
            "reasons": reasons or ["accepted"],
        }

    @staticmethod
    def _required_metric(
        metrics: Dict[str, Any],
        metric_key: str,
        *,
        context: str,
    ) -> float:
        if metric_key not in metrics or metrics[metric_key] is None:
            raise ValueError(f"{context} metric is missing: {metric_key}")
        try:
            value = float(metrics[metric_key])
        except (TypeError, ValueError) as exc:
            raise ValueError(f"{context} metric is not numeric: {metric_key}") from exc
        if not math.isfinite(value):
            raise ValueError(f"{context} metric is not finite: {metric_key}")
        return value

    @staticmethod
    def _objective_metric_key(objective: str) -> str:
        from validation_workflow.UnifiedWFAConfig_validation_workflow import objective_identity
        return objective_identity(objective)[0]

    @staticmethod
    def _objective_label(objective: str) -> str:
        from validation_workflow.UnifiedWFAConfig_validation_workflow import objective_identity
        return objective_identity(objective)[1]

    @staticmethod
    def _semantic_combo(params: Dict[str, Any]) -> str:
        combo = params or {"policy": "fixed"}
        return json.dumps(combo, sort_keys=True, ensure_ascii=False)

    @staticmethod
    def _semantic_combo_suffix(params: Dict[str, Any]) -> str:
        return canonical_parameter_suffix(params)

    @staticmethod
    def _candidate_cache_key(candidate: Dict[str, Any]) -> str:
        params = candidate.get("params", {}) if isinstance(candidate, dict) else {}
        return json.dumps(params, sort_keys=True, ensure_ascii=True)

    @classmethod
    def _window_backtest_id(
        cls,
        *,
        window_id: int,
        objective: str,
        params: Dict[str, Any],
    ) -> str:
        combo_slug = "_".join(
            f"{cls._slug(key)}_{cls._slug(value)}"
            for key, value in (params or {}).items()
        )
        if not combo_slug:
            combo_slug = "fixed_policy"
        return f"wfa_window_{int(window_id):03d}_{cls._slug(objective)}_{combo_slug}"

    @staticmethod
    def _tag_window_backtest_result(
        result: Any,
        *,
        backtest_id: str,
        window_id: int,
        objective: str,
        window: Dict[str, pd.Timestamp],
        params: Dict[str, Any],
        workflow: str,
    ) -> None:
        if result is None:
            return
        candidate_id = validate_canonical_candidate_id(
            getattr(result, "strategy_id", "")
        )
        config = getattr(result, "config", None)
        if not isinstance(config, dict):
            raise ValueError("WFA window result config is required")
        if str(config.get("strategy_id") or "") != candidate_id:
            raise ValueError(
                "WFA window Python strategy_id does not match Rust candidate_id"
            )
        config["resolved_params"] = dict(params or {})
        metadata = config.get("metadata")
        if not isinstance(metadata, dict):
            metadata = {}
        metadata.update(
            {
                "source_workflow": str(workflow or "walk_forward_analysis"),
                "candidate_id": candidate_id,
                "backtest_id": str(backtest_id),
                "wfa_window_id": int(window_id),
                "wfa_objective": str(objective),
                "train_start": str(window.get("train_start")),
                "train_end": str(window.get("train_end")),
                "test_start": str(window.get("test_start")),
                "test_end": str(window.get("test_end")),
            }
        )
        config["metadata"] = metadata

    @staticmethod
    def _exposure_ratio(equity_curve: pd.DataFrame) -> float:
        validated = UnifiedPortfolioWFARunner._validated_equity_contract(equity_curve)
        exposure = validated["Gross_exposure"].abs()
        return float((exposure > 1e-12).mean())

    @staticmethod
    def _nonzero_return_days(equity_curve: pd.DataFrame) -> int:
        validated = UnifiedPortfolioWFARunner._validated_equity_contract(equity_curve)
        returns = validated["Portfolio_return"]
        if len(returns) < 2:
            return 0
        return int((returns.iloc[1:].abs() > 1e-12).sum())

    @staticmethod
    def _strategy_max_lookback_days(
        config: Dict[str, Any], params: Optional[Dict[str, Any]] = None
    ) -> int:
        values: List[int] = []
        tokens = ("period", "window", "lookback", "sma", "ema", "ma")
        domains = (
            config.get("parameter_domains", {})
            if isinstance(config.get("parameter_domains"), dict)
            else {}
        )

        def domain_max(param_name: str) -> Optional[int]:
            if isinstance(params, dict) and param_name in params:
                try:
                    parsed = int(params[param_name])
                    return parsed if parsed > 0 else None
                except (TypeError, ValueError):
                    return None
            spec = domains.get(param_name)
            raw_values: List[Any] = []
            if isinstance(spec, list):
                raw_values = spec
            elif isinstance(spec, dict):
                if isinstance(spec.get("values"), list):
                    raw_values = spec["values"]
                elif spec.get("type") == "range":
                    raw_values = [spec.get("start"), spec.get("end")]
            numeric: List[int] = []
            for item in raw_values:
                try:
                    parsed = int(item)
                except (TypeError, ValueError):
                    continue
                if parsed > 0:
                    numeric.append(parsed)
            return max(numeric) if numeric else None

        def visit(value: Any, key_hint: str = "") -> None:
            key_lower = str(key_hint or "").lower()
            if isinstance(value, dict):
                if set(value.keys()) == {"param_ref"} and any(
                    token in key_lower for token in tokens
                ):
                    resolved = domain_max(str(value.get("param_ref")))
                    if resolved is not None:
                        values.append(resolved)
                    return
                for key, item in value.items():
                    visit(item, str(key))
                return
            if isinstance(value, list):
                for item in value:
                    visit(item, key_hint)
                return
            if not any(token in key_lower for token in tokens):
                return
            try:
                parsed = int(value)
            except (TypeError, ValueError):
                return
            if parsed > 0:
                values.append(parsed)

        visit(config.get("computed_fields", []))
        visit(config.get("indicators", []))
        visit(config.get("features", []))
        if isinstance(params, dict):
            visit(params)
        return max(values) if values else 0

    @staticmethod
    def _ratio_or_none(value: Any) -> Optional[float]:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return None
        if not np.isfinite(parsed) or parsed <= 0.0 or parsed >= 1.0:
            return None
        return parsed

    @staticmethod
    def _nonnegative_float(value: Any, *, default: float) -> float:
        try:
            parsed = float(value)
        except (TypeError, ValueError):
            return default
        if not np.isfinite(parsed):
            return default
        return max(0.0, parsed)

    @staticmethod
    def _first_present(*values: Any) -> Any:
        for value in values:
            if value is not None:
                return value
        return None

    @staticmethod
    def _bool_config(value: Any, *, default: bool) -> bool:
        if value is None:
            return default
        if isinstance(value, bool):
            return value
        try:
            if pd.isna(value):
                return default
        except (TypeError, ValueError):
            pass
        if isinstance(value, str):
            text = value.strip().lower()
            if not text:
                return default
            if text in {"1", "true", "yes", "y", "on"}:
                return True
            if text in {"0", "false", "no", "n", "off"}:
                return False
        try:
            return bool(int(value))
        except (TypeError, ValueError):
            return bool(value)

    @staticmethod
    def _slug(value: Any) -> str:
        text = str(value).strip().replace(" ", "-").replace("/", "-").replace("\\", "-")
        return (
            "".join(
                ch if ch.isalnum() or ch in {"-", "_"} else "-" for ch in text
            ).strip("-_")
            or "value"
        )

    @staticmethod
    def _positive_int(value: Any, *, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed > 0 else default

    @staticmethod
    def _nonnegative_int(value: Any, *, default: int) -> int:
        try:
            parsed = int(value)
        except (TypeError, ValueError):
            return default
        return parsed if parsed >= 0 else default
