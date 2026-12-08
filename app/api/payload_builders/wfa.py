from __future__ import annotations

import copy
import hashlib
import json
import math
from pathlib import Path
from typing import Any, Dict, List, Optional, cast

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from app.api.shared_chart_series import SharedChartSeriesStore
from runtime_contracts.windows_path_io import io_path, read_bytes

from .payload_support import (
    WFA_DASHBOARD_SCHEMA_VERSION,
)

# Mixin attributes are supplied by AppPayloadService composition.
# mypy: disable-error-code="attr-defined"


class _WfaPayloadMixin:
    def publish_wfa_dashboard_read_projection(self, run_id: str, path: Path) -> None:
        """Publish the dashboard and its verified summary with their input identities."""

        from app.runtime.result_package import ResultPackageError

        store = self.registry.result_packages
        config_path = self._snapshot_path(run_id, "wfa_run.json")
        try:
            with store.read_scope():
                package = store.load_committed(run_id)
                sources = {
                    item["relative_path"]: item["content_hash"]
                    for item in package["artifacts"]
                    if item["artifact_type"] in {
                        "wfa_parquet", "wfa_candidate_diagnostics_parquet", "audit_sidecar",
                    }
                }
                if not sources or not config_path.is_file():
                    return
                for relative in sources:
                    store.verify_artifact_path(run_id, store.app_root / relative)
                config_hash = hashlib.sha256(read_bytes(config_path)).hexdigest()
                raw = read_bytes(path)
                payload = json.loads(raw)
                summary = self.project_wfa_summary(run_id, payload["strategy_summary"])
                if (
                    raw != read_bytes(path)
                    or config_hash != hashlib.sha256(read_bytes(config_path)).hexdigest()
                ):
                    return
        except ResultPackageError as exc:
            if not exc.is_preverification_absence:
                raise
            return
        projection_path = path.with_name("wfa_dashboard_summary.json")
        response_path = path.with_name("wfa_dashboard_response.json")
        SharedChartSeriesStore.write_json(response_path, {**payload, "strategy_summary": summary})
        response_hash = hashlib.sha256(read_bytes(response_path)).hexdigest()
        SharedChartSeriesStore.write_json(projection_path, {
            "schema_version": "wfa_dashboard_summary.v2",
            "run_id": run_id,
            "dashboard_hash": hashlib.sha256(raw).hexdigest(),
            "response_hash": response_hash,
            "config_hash": config_hash,
            "source_hashes": sources,
            "source_refs": payload["artifact_source_refs"],
        })
        self.registry.append_result_package_artifacts(
            run_id=run_id,
            artifacts=[
                {"path": path, "artifact_type": "wfa_dashboard_payload_json",
                 "schema_version": WFA_DASHBOARD_SCHEMA_VERSION, "row_count": len(payload["rows"])},
                {"path": projection_path, "artifact_type": "wfa_dashboard_summary_json",
                 "schema_version": "wfa_dashboard_summary.v2", "row_count": 1},
                {"path": response_path, "artifact_type": "wfa_dashboard_response_json",
                 "schema_version": WFA_DASHBOARD_SCHEMA_VERSION, "row_count": len(payload["rows"])},
            ],
            replace_artifact_types={
                "wfa_dashboard_payload_json", "wfa_dashboard_summary_json", "wfa_dashboard_response_json",
            },
        )

    def project_wfa_summary(self, run_id: str, summary: Dict[str, Any]) -> Dict[str, Any]:
        store = self.registry.result_packages
        package = store.load_committed(run_id)
        sidecars = [a for a in package['artifacts'] if a.get('artifact_type') == 'audit_sidecar']
        if not sidecars:
            return summary
        parquet = self._wfa_dashboard_artifact_path(run_id)
        if parquet is None:
            raise ValueError('WFA summary: missing WFA artifact')
        path = self._select_wfa_sidecar_path(
            [self.registry.app_paths['root'] / a['relative_path'] for a in sidecars],
            parquet,
        )
        if path is None:
            raise ValueError('WFA summary: invalid committed sidecar')
        store.verify_artifact_path(run_id, path)
        with open(io_path(path), encoding='utf-8') as handle:
            metadata = json.load(handle)
        if not isinstance(metadata, dict) or metadata.get('row_contract') != 'selected_optimum_per_window':
            raise ValueError('WFA summary: invalid sidecar')
        workflow = metadata.get('workflow')
        if workflow not in ('walk_forward_analysis', 'rolling_validation'):
            raise ValueError('WFA summary: invalid workflow')
        if 'source_context' not in metadata:
            return summary
        context = metadata['source_context']
        if not isinstance(context, dict) or not isinstance(context.get('normalized_strategy_run'), dict):
            raise ValueError('WFA summary: invalid source context')
        source = context['normalized_strategy_run']
        if 'allocation_search' in context:
            search = context['allocation_search']
            template = context.get('allocation_search_template')
            if not isinstance(search, dict) or search.get('target') not in ('allocation', 'action') or not isinstance(template, dict):
                raise ValueError('WFA summary: invalid allocation search')
            index = search.get('action_index')
            if (search['target'] == 'action' and (isinstance(index, bool) or not isinstance(index, int) or index < 0)) or (search['target'] == 'allocation' and 'action_index' in search):
                raise ValueError('WFA summary: invalid action index')
            candidates = search.get('candidates')
            domains = template.get('parameter_domains')
            profile = domains.get('allocation_profile') if isinstance(domains, dict) else None
            if not isinstance(candidates, list) or not candidates or any(not isinstance(c, dict) or not isinstance(c.get('id'), str) or not c['id'] for c in candidates):
                raise ValueError('WFA summary: invalid candidates')
            ids = [c['id'] for c in candidates]
            if not isinstance(profile, dict) or profile.get('type') != 'set' or not isinstance(profile.get('values'), list) or len(set(ids)) != len(ids) or profile['values'] != ids:
                raise ValueError('WFA summary: allocation profile IDs differ')
        else:
            domains = source.get('parameter_domains')
        if not isinstance(domains, dict):
            raise ValueError('WFA summary: invalid parameter domains')
        projected = dict(summary)
        projected.update(workflow_id=workflow, workflow_label=self._workflow_label(workflow),
                         parameter_domains=copy.deepcopy(domains), parameter_domain_label=self._render_parameter_domains(domains))
        return projected

    @staticmethod
    def _unique_wfa_child_rows(rows):
        unique = {}
        for row in rows:
            ref = row.get("linked_backtest") or {}
            key = (row.get("window_id"), ref.get("run_id"), ref.get("backtest_id"))
            if key in unique and unique[key].get("oos_closed_trade_count") != row.get("oos_closed_trade_count"):
                raise ValueError("WFA duplicate child trade counts differ")
            unique.setdefault(key, row)
        return list(unique.values())

    @staticmethod
    def _saved_window_group_summary(rows):
        unique = _WfaPayloadMixin._unique_wfa_child_rows(rows)
        counts = [row.get("oos_closed_trade_count") for row in unique]
        trade_count = sum(int(value) for value in counts) if counts and all(not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value) and value >= 0 and float(value).is_integer() for value in counts) else None
        statuses = [str(row.get("review_status") or "").strip().lower() for row in rows]
        review = any(row.get("accepted") is False or status == "review" for row, status in zip(rows, statuses))
        passed = bool(rows) and all(row.get("accepted") is True or status == "pass" for row, status in zip(rows, statuses)) and not review
        return {"selected_window_count": len({row.get("window_id") for row in rows}),
                "trade_count": trade_count, "profit_factor": None, "win_rate": None,
                "robust_score": None, "accepted": True if passed else False if review else None,
                "review_status": "Pass" if passed else "Review" if review else "Unknown",
                "selected_window_review_count": len({row.get("window_id") for row, status in zip(rows, statuses) if row.get("accepted") is False or status == "review"}),
                "acceptance_reasons": sorted({str(row.get("acceptance_reasons")) for row in rows if row.get("acceptance_reasons")})}

    @staticmethod
    def _saved_research_summary(metadata, rows, selected_count):
        def valid_count(value):
            return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value) and value >= 0 and float(value).is_integer()
        counts = [v for v in [metadata.get("candidate_count"), *(row.get("candidate_count") for row in rows)] if valid_count(v)]
        count = counts[0] if counts and all(v == counts[0] for v in counts) else None
        workflows = {str(v) for v in [metadata.get("workflow"), *(row.get("workflow") for row in rows)] if v}
        inferred = "unknown"
        if count is not None and count >= 1:
            if workflows == {"rolling_validation"} and count == 1:
                inferred = "fixed_policy_validation"
            elif workflows and workflows <= {"walk_forward_analysis", "window_is_optimization"}:
                inferred = "fixed_parameter_validation" if count == 1 else "is_optimization"
        mode = metadata.get("research_mode")
        if mode not in {"is_optimization", "fixed_parameter_validation", "fixed_policy_validation"}:
            mode = inferred
        elif ((counts and count is None)
              or (count is not None and ((mode == "is_optimization" and count <= 1)
                  or (mode in {"fixed_parameter_validation", "fixed_policy_validation"} and count != 1)))
              or (workflows and (inferred == "unknown" or mode != inferred))):
            mode = "unknown"
        return {"research_mode": mode, "search_candidate_count": int(count) if valid_count(count) else None,
                "selected_parameter_set_count": selected_count}

    def ensure_wfa_dashboard_payload(
        self,
        run_id: str,
        *,
        force: bool = False,
    ) -> Path:
        path = self._chart_path(run_id, "wfa_dashboard_payload.json")
        if path.exists() and not force:
            cached_payload = self._load_json(path, {})
            if (
                isinstance(cached_payload, dict)
                and cached_payload.get("schema_version") == WFA_DASHBOARD_SCHEMA_VERSION
                and cached_payload.get("projection_revision") == "saved_window_verdict.v4"
                and self._payload_source_refs_exist(cached_payload)
                and all(str(source) in cached_payload.get('artifact_source_refs', [])
                    for source in self._artifact_paths(run_id, 'wfa_candidate_diagnostics_parquet'))
            ):
                return path
        wfa_path = self._wfa_dashboard_artifact_path(run_id)
        if wfa_path is None:
            raise FileNotFoundError(
                "wfa dashboard requires selected-optimum WFA parquet"
            )
        wfa_metadata = self._wfa_sidecar_metadata(run_id, wfa_path)
        df = pd.read_parquet(io_path(wfa_path))
        source_row_count = int(len(df))
        diagnostic_rows: List[Dict[str, Any]] = []
        if "wfa_row_type" not in df.columns:
            raise ValueError("WFA artifact requires canonical wfa_row_type")
        row_type = df["wfa_row_type"].fillna("").astype(str)
        diagnostic_df = df[row_type != "selected_optimum"].copy()
        if not diagnostic_df.empty:
            diagnostic_rows = self._records_from_frame(diagnostic_df)
        df = df[row_type == "selected_optimum"].copy()
        diagnostic_artifacts = [
            str(path)
            for path in self._artifact_paths(
                run_id, "wfa_candidate_diagnostics_parquet"
            )
        ]
        if diagnostic_artifacts:
            diagnostic_rows = []
            for source in diagnostic_artifacts:
                if len(diagnostic_rows) >= 500:
                    break
                parquet = pq.ParquetFile(io_path(source))
                for batch in parquet.iter_batches(batch_size=500):
                    remaining = 500 - len(diagnostic_rows)
                    diagnostic_rows.extend(self._records_from_frame(batch.slice(0, remaining).to_pandas()))
                    if len(diagnostic_rows) >= 500:
                        break
        if df.empty:
            outcomes = wfa_metadata.get("selection_outcomes") or []
            if not diagnostic_rows or not outcomes or not all(isinstance(item, dict) and item.get("status") == "not_selected" and item.get("reason") in ("no_eligible_candidates", "no_rankable_candidates") for item in outcomes):
                raise ValueError("WFA diagnostic-only evidence is incomplete")
        for diagnostic in diagnostic_rows:
            diagnostic['semantic_combo'] = self._parse_semantic_combo(diagnostic.get('semantic_combo'))
        metric_priority = [
            "oos_sharpe",
            "oos_calmar",
            "oos_total_return",
            "is_sharpe",
            "is_calmar",
        ]
        objective = "is_sharpe"
        for key in metric_priority:
            if key not in df.columns:
                continue
            numeric = pd.to_numeric(df[key], errors="coerce")
            if numeric.notna().any():
                objective = key
                break
        evidence_metric = (
            "Sharpe"
            if "sharpe" in objective
            else "Calmar"
            if "calmar" in objective
            else "Metric"
        )
        rows: List[Dict[str, Any]] = []
        for record in self._records_from_frame(df):
            combo = self._parse_semantic_combo(record.get("semantic_combo"))
            row_objective = str(record.get("objective") or objective)
            row_selection_metric = record.get("selection_metric") if record.get("selection_source") == "fixed_policy" else record.get("selection_metric") or row_objective
            oos_portfolio = self._parse_json_object(record.get("oos_portfolio_json"))
            native_summary = oos_portfolio.get("native_summary") or {}
            native_performance = native_summary.get("performance") or {}
            native_trades = native_summary.get("trade_summary") or oos_portfolio.get("native_trade_summary") or {}
            if native_trades.get("available") is not True:
                native_trades = {}
            oos_risk_gate_summary = self._parse_json_object(
                record.get("oos_risk_gate_summary_json")
            )
            rows.append(
                {
                    "window_id": int(record.get("window_id", 0) or 0),
                    "semantic_combo": combo,
                    "objective": row_objective,
                    "is_sharpe": self._as_float(record.get("is_sharpe")),
                    "is_calmar": self._as_float(record.get("is_calmar")),
                    "oos_sharpe": self._as_float(record.get("oos_sharpe")),
                    "oos_calmar": self._as_float(record.get("oos_calmar")),
                    "oos_total_return": self._as_float(record.get("oos_total_return")),
                    "train_start_date": self._to_iso(
                        record.get("train_start_date") or record.get("train_start")
                    ),
                    "train_end_date": self._to_iso(
                        record.get("train_end_date") or record.get("train_end")
                    ),
                    "test_start_date": self._to_iso(
                        record.get("test_start_date") or record.get("test_start")
                    ),
                    "test_end_date": self._to_iso(
                        record.get("test_end_date") or record.get("test_end")
                    ),
                    "strategy_mode": record.get("strategy_mode"),
                    "execution_plan_hash": record.get("execution_plan_hash"),
                    "linked_backtest": self._record_backtest_ref(record)
                    or self._match_backtest_ref(
                        execution_plan_hash=record.get("execution_plan_hash"),
                        semantic_combo=combo,
                    ),
                    "selection_source": record.get("selection_source"),
                    "selection_rank": self._as_float(record.get("selection_rank")),
                    "selection_metric": row_selection_metric,
                    "selection_evidence": record.get("selection_evidence")
                    or f"rank=1 by IS {evidence_metric}",
                    "candidate_count": self._as_float(record.get("candidate_count")),
                    "total_candidate_count": self._as_float(
                        record.get("total_candidate_count")
                    ),
                    "candidate_budget": self._finite_or_none(
                        record.get("candidate_budget")
                    ),
                    "candidate_budget_applied": self._optional_bool(
                        record.get("candidate_budget_applied")
                    ),
                    "candidate_budget_policy": record.get("candidate_budget_policy"),
                    "candidate_budget_method": record.get("candidate_budget_method"),
                    "candidate_budget_seed": self._finite_or_none(
                        record.get("candidate_budget_seed")
                    ),
                    "selection_pool_count": self._as_float(
                        record.get("selection_pool_count")
                    ),
                    "rankable_count": self._as_float(record.get("rankable_count")),
                    "selection_pool_total_count": self._as_float(
                        record.get("selection_pool_total_count")
                    ),
                    "selection_constraints_applied": self._optional_bool(
                        record.get("selection_constraints_applied")
                    )
                    or False,
                    "candidate_viability_pass": (
                        True
                        if self._optional_bool(record.get("candidate_viability_pass"))
                        is None
                        else self._optional_bool(record.get("candidate_viability_pass"))
                    ),
                    "candidate_viability_reasons": record.get(
                        "candidate_viability_reasons"
                    ),
                    "is_active_rebalance_count": self._as_float(
                        record.get("is_active_rebalance_count")
                    ),
                    "is_exposure_ratio": self._as_float(
                        record.get("is_exposure_ratio")
                    ),
                    "is_nonzero_return_days": self._as_float(
                        record.get("is_nonzero_return_days")
                    ),
                    "candidate_max_lookback": self._as_float(
                        record.get("candidate_max_lookback")
                    ),
                    "accepted": self._optional_bool(record.get("accepted")),
                    "review_status": record.get("review_status"),
                    "acceptance_reasons": record.get("acceptance_reasons"),
                    "wfa_row_type": record.get("wfa_row_type", "selected_optimum"),
                    "workflow": record.get("workflow"),
                    "oos_profit_factor": self._finite_or_none(record.get("oos_profit_factor") if record.get("oos_profit_factor") is not None else native_trades.get("profit_factor")),
                    "oos_win_rate": self._finite_or_none(record.get("oos_win_rate") if record.get("oos_win_rate") is not None else native_trades.get("completed_cycle_win_rate")),
                    "oos_max_drawdown": self._finite_or_none(record.get("oos_max_drawdown") if record.get("oos_max_drawdown") is not None else native_performance.get("Max_drawdown")),
                    "oos_closed_trade_count": self._finite_or_none(record.get("oos_closed_trade_count") if record.get("oos_closed_trade_count") is not None else native_trades.get("completed_count")),
                    "oos_winning_trade_count": self._finite_or_none(record.get("oos_winning_trade_count") if record.get("oos_winning_trade_count") is not None else native_trades.get("winning_count")),
                    "oos_portfolio": oos_portfolio,
                    "oos_rebalance_count": self._finite_or_none(
                        oos_portfolio.get("active_rebalance_count")
                    ),
                    "oos_avg_exposure": self._finite_or_none(
                        oos_portfolio.get("avg_exposure")
                    ),
                    "oos_avg_holdings": self._finite_or_none(
                        oos_portfolio.get("avg_holdings")
                    ),
                    "oos_total_turnover": self._finite_or_none(
                        oos_portfolio.get("total_turnover")
                    ),
                    "oos_cost_drag": self._finite_or_none(
                        oos_portfolio.get("cost_drag")
                    ),
                    "is_risk_gate_event_count": self._finite_or_none(
                        record.get("is_risk_gate_event_count")
                    ),
                    "oos_risk_gate_event_count": self._finite_or_none(
                        record.get("oos_risk_gate_event_count")
                        if record.get("oos_risk_gate_event_count") is not None
                        else oos_portfolio.get("risk_gate_event_count")
                    ),
                    "oos_risk_gate_summary": oos_risk_gate_summary
                    or oos_portfolio.get("risk_gate_summary")
                    or {},
                }
            )
        combo_groups: Dict[str, List[Dict[str, Any]]] = {}
        for row in rows:
            combo_key = json.dumps(row.get("semantic_combo", {}), sort_keys=True)
            combo_groups.setdefault(combo_key, []).append(row)
        grouped_rows: List[Dict[str, Any]] = []
        clustering_input: List[Dict[str, Any]] = []
        for combo_key, combo_rows in combo_groups.items():
            unique_rows = self._unique_wfa_child_rows(combo_rows)
            summary = {
                "combo_key": combo_key,
                "label": self._semantic_combo_label(combo_rows[0].get("semantic_combo", {})),
                "params": combo_rows[0].get("semantic_combo", {}),
                "mean_is_sharpe": self._mean(unique_rows, "is_sharpe"),
                "mean_is_calmar": self._mean(unique_rows, "is_calmar"),
                "mean_oos_sharpe": self._mean(unique_rows, "oos_sharpe"),
                "mean_oos_calmar": self._mean(unique_rows, "oos_calmar"),
                "oos_std": self._std(unique_rows, "oos_sharpe"),
                "max_drawdown": self._mean(unique_rows, "oos_max_drawdown"),
                "diagnostic_scope": "mean_of_distinct_window_accounts",
                "oos_is_ratio": None,
                "selection_evidence": combo_rows[0].get("selection_evidence"),
                **self._saved_window_group_summary(combo_rows),
            }
            saved_config = wfa_metadata.get("acceptance_config")
            if isinstance(saved_config, dict):
                from validation_workflow.WFAAcceptanceEvaluator_validation_workflow import WFAAcceptanceEvaluator
                diagnostic = WFAAcceptanceEvaluator(saved_config).evaluate(summary)
                summary["robust_score"] = diagnostic.robust_score
                summary["oos_is_ratio"] = diagnostic.metrics.get("oos_is_ratio")
            grouped_rows.append({**summary, "rows": combo_rows})
            clustering_input.append(summary)
        cluster_summary = self.robust_selector.cluster_candidates(
            clustering_input,
            representative_mode="cluster_median",
        )
        linked_backtest_run_ids = sorted(
            {
                str(row.get("linked_backtest", {}).get("run_id"))
                for row in rows
                if isinstance(row.get("linked_backtest"), dict)
                and str(row.get("linked_backtest", {}).get("run_id", "")).strip()
            }
        )
        cluster_lookup: Dict[str, Dict[str, Any]] = {}
        for cluster in cluster_summary.get("clusters", []):
            cluster_rows = cluster.get("rows", []) if isinstance(cluster, dict) else []
            selected_window_count = 0
            for cluster_row in cluster_rows:
                if not isinstance(cluster_row, dict):
                    continue
                raw_combo_key = cluster_row.get("combo_key")
                if raw_combo_key:
                    cluster_lookup[str(raw_combo_key)] = cluster
                selected_window_count += int(
                    cluster_row.get("selected_window_count") or 0
                )
            if isinstance(cluster, dict):
                cluster["unique_set_count"] = cluster.get("size", len(cluster_rows))
                cluster["selected_window_count"] = selected_window_count
        enriched_grouped_rows: List[Dict[str, Any]] = []
        for group in grouped_rows:
            cluster = cluster_lookup.get(str(group.get("combo_key")))
            enriched_grouped_rows.append(
                {
                    **group,
                    "representative_type": "Fixed policy" if wfa_metadata.get("workflow") == "rolling_validation" else "IS Window Optimum",
                    "source": "Configured policy" if wfa_metadata.get("workflow") == "rolling_validation" else "Walk-Forward IS optimization",
                    "cluster_id": cluster.get("cluster_id") if cluster else None,
                    "cluster_size": cluster.get("unique_set_count")
                    if cluster
                    else None,
                    "local_plateau_score": None,
                    "candidate_key": group.get("combo_key"),
                    "wfa_pack_inclusion_reason": group.get("selection_evidence"),
                }
            )

        workflow_values = {
            str(row.get("workflow") or "").strip()
            for row in rows
            if str(row.get("workflow") or "").strip()
        }
        batch_workflow = (
            "rolling_validation"
            if workflow_values == {"rolling_validation"}
            else "window_is_optimization"
        )
        windowing_metadata = self._wfa_windowing_metadata(df, rows, wfa_metadata)
        selection_constraints_metadata = self._wfa_selection_constraints_metadata(
            df, rows, wfa_metadata
        )
        candidate_budget_metadata = self._wfa_candidate_budget_metadata(
            df, rows, wfa_metadata
        )
        batch_metadata = {
            "workflow": batch_workflow,
            "source_workflows": sorted(workflow_values),
            "row_contract": "selected_optimum_per_window",
            "source_run_id": linked_backtest_run_ids[0]
            if len(linked_backtest_run_ids) == 1
            else None,
            "linked_backtest_run_ids": linked_backtest_run_ids,
            "review_mode": "run_center_wfa",
            "pack_strategy": None,
            "candidate_count": len(grouped_rows),
            **self._saved_research_summary(wfa_metadata, rows, len(grouped_rows)),
            "source_row_count": source_row_count,
            "selected_row_count": len(rows),
            "diagnostic_row_count": len(diagnostic_rows),
            "diagnostic_artifacts": diagnostic_artifacts,
            "legacy_grid_detected": False,
            "windowing": windowing_metadata,
            "warmup_projection": copy.deepcopy(wfa_metadata.get("warmup_projection")),
            "selection_outcomes": copy.deepcopy(wfa_metadata.get("selection_outcomes") or []),
            "acceptance_config": copy.deepcopy(wfa_metadata.get("acceptance_config")),
            "actual_window_count": wfa_metadata.get("window_count"),
            "selection_constraints": selection_constraints_metadata,
            "candidate_budget": candidate_budget_metadata,
        }
        metric_columns = [
            col
            for col in metric_priority
            if col in df.columns
            and pd.to_numeric(df[col], errors="coerce").notna().any()
        ]
        if rows:
            timeline_df = df.groupby("window_id", as_index=False)[metric_columns].mean(
                numeric_only=True
            )
        else:
            timeline_df = pd.DataFrame(columns=["window_id", *metric_columns])
        date_fields = [
            ("train_start_date", ["train_start_date", "train_start"]),
            ("train_end_date", ["train_end_date", "train_end"]),
            ("test_start_date", ["test_start_date", "test_start"]),
            ("test_end_date", ["test_end_date", "test_end"]),
        ]
        for output_field, candidates in date_fields:
            field = next(
                (candidate for candidate in candidates if candidate in df.columns), ""
            )
            if field:
                first_values = (
                    df.groupby("window_id", as_index=False)[[field]]
                    .first()
                    .rename(columns={field: f"__{output_field}"})
                )
                timeline_df = timeline_df.merge(
                    first_values, on="window_id", how="left"
                )
        timeline: List[Dict[str, Any]] = []
        for record in self._records_from_frame(timeline_df):
            base_record = {
                key: value
                for key, value in record.items()
                if not str(key).startswith("__")
            }
            timeline.append(
                {
                    **base_record,
                    "train_start_date": self._to_iso(record.get("__train_start_date")),
                    "train_end_date": self._to_iso(record.get("__train_end_date")),
                    "test_start_date": self._to_iso(record.get("__test_start_date")),
                    "test_end_date": self._to_iso(record.get("__test_end_date")),
                }
            )
        portfolio_window_summary = self._wfa_portfolio_window_summary(rows)
        strategy_summary = self._strategy_summary(run_id)
        annualization = wfa_metadata.get("annualization")
        if isinstance(annualization, dict):
            if annualization.get("account_model") == "usdt_perpetual":
                periods = annualization.get("periods_per_year")
                rate = annualization.get("risk_free_rate_annual")
                if (
                    isinstance(periods, bool) or not isinstance(periods, (int, float))
                    or not math.isfinite(periods) or periods <= 0
                    or isinstance(rate, bool) or not isinstance(rate, (int, float))
                    or not math.isfinite(rate)
                    or annualization.get("valuation_projection")
                    != "last_account_equity_per_source_session_with_opening_cash_anchor.v1"
                ):
                    raise ValueError("WFA native annualization metadata is invalid")
            elif (
                annualization.get("schema_version") != "metrics_annualization.v1"
                or annualization.get("basis") != "session_close_projection"
                or annualization.get("projection_policy")
                != "last_accepted_equity_per_session"
            ):
                raise ValueError("WFA annualization metadata is invalid")
            strategy_summary["annualization"] = copy.deepcopy(annualization)
        else:
            strategy_summary["annualization"] = {
                "schema_version": "metrics_annualization.unavailable",
                "status": "unavailable",
                "reason": "canonical_wfa_metadata_missing",
            }
        payload = {
            "schema_version": WFA_DASHBOARD_SCHEMA_VERSION,
            "projection_revision": "saved_window_verdict.v4",
            "contract_id": "lo2cin4bt-app-wfa-dashboard-payload-v1",
            "run_id": run_id,
            "objective": objective,
            "strategy_summary": strategy_summary,
            "rows": rows,
            "combo_groups": enriched_grouped_rows,
            "cluster_summary": cluster_summary,
            "timeline": timeline,
            "portfolio_window_summary": portfolio_window_summary,
            "batch_metadata": batch_metadata,
            "diagnostic_rows": diagnostic_rows[:500],
            "truth_source_policy": self._truth_source_policy(),
            "truth_warnings": sorted(
                {
                    str(value)
                    for row in rows
                    if isinstance(row, dict)
                    for value in row.get("warnings", [])
                    if value not in (None, "")
                }
            ),
            "generated_at": self._now_iso(),
            "artifact_source_refs": [str(wfa_path), *diagnostic_artifacts],
        }
        self._write_json(path, payload)
        return path

    def _load_future_live_search_config(self, run_id: str) -> Dict[str, Any]:
        wfa_dir = self.repo_root / "workspace" / "wfa"
        candidates = [
            wfa_dir / f"wfa-shortlist-{run_id}.user.json",
            wfa_dir / "wfa-latest.user.json",
        ]
        for path in candidates:
            config = self._load_json(path, None)
            if not isinstance(config, dict):
                continue
            optimizer = config.get("wfa_config", {}).get("optimizer", {})
            if not isinstance(optimizer, dict) or not optimizer:
                continue
            return {
                "label": "Future live-search config",
                "source_filename": path.name,
                "config_path": str(path),
                "mode": str(optimizer.get("mode", "") or "").strip() or None,
                "sampler": str(optimizer.get("sampler", "") or "").strip() or None,
                "n_trials": optimizer.get("n_trials"),
                "n_startup_trials": optimizer.get("n_startup_trials"),
                "multivariate": optimizer.get("multivariate"),
                "timeout_seconds": optimizer.get("timeout_seconds"),
                "note": "This is configuration for a future live search, not something consumed by this completed sweep.",
                "ranking": config.get("wfa_config", {}).get("ranking", {}),
                "acceptance": config.get("wfa_config", {}).get("acceptance", {}),
                "robust_selection": config.get("wfa_config", {}).get(
                    "robust_selection", {}
                ),
            }
        return {}

    @staticmethod
    def _deep_merge(base: Dict[str, Any], override: Dict[str, Any]) -> Dict[str, Any]:
        merged = copy.deepcopy(base or {})
        for key, value in (override or {}).items():
            if isinstance(value, dict) and isinstance(merged.get(key), dict):
                merged[key] = _WfaPayloadMixin._deep_merge(merged.get(key, {}), value)
            else:
                merged[key] = value
        return merged

    def _wfa_portfolio_window_summary(
        self, rows: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        allocation_by_window: List[Dict[str, Any]] = []
        contribution_by_window: List[Dict[str, Any]] = []
        asset_summary: Dict[str, Dict[str, Any]] = {}

        for row in rows:
            snapshot = (
                row.get("oos_portfolio", {})
                if isinstance(row.get("oos_portfolio"), dict)
                else {}
            )
            allocation = (
                snapshot.get("allocation", [])
                if isinstance(snapshot.get("allocation"), list)
                else []
            )
            contribution = (
                snapshot.get("contribution", [])
                if isinstance(snapshot.get("contribution"), list)
                else []
            )
            if allocation:
                allocation_by_window.append(
                    {
                        "window_id": row.get("window_id"),
                        "semantic_combo": row.get("semantic_combo", {}),
                        "test_start_date": row.get("test_start_date"),
                        "test_end_date": row.get("test_end_date"),
                        "avg_exposure": row.get("oos_avg_exposure"),
                        "avg_holdings": row.get("oos_avg_holdings"),
                        "active_rebalance_count": row.get("oos_rebalance_count"),
                        "risk_gate_event_count": row.get("oos_risk_gate_event_count"),
                        "weights": allocation,
                    }
                )
            if contribution:
                contribution_by_window.append(
                    {
                        "window_id": row.get("window_id"),
                        "semantic_combo": row.get("semantic_combo", {}),
                        "test_start_date": row.get("test_start_date"),
                        "test_end_date": row.get("test_end_date"),
                        "contributions": contribution,
                    }
                )
            for item in allocation:
                if not isinstance(item, dict):
                    continue
                asset = str(item.get("asset") or "").strip()
                if not asset:
                    continue
                bucket = asset_summary.setdefault(
                    asset,
                    {
                        "asset": asset,
                        "avg_weight_values": [],
                        "last_weight_values": [],
                        "active_windows": 0,
                        "return_contribution": 0.0,
                    },
                )
                avg_weight = self._finite_or_none(item.get("avg_weight"))
                last_weight = self._finite_or_none(item.get("last_weight"))
                if avg_weight is not None:
                    bucket["avg_weight_values"].append(avg_weight)
                    if abs(avg_weight) > 1e-12:
                        bucket["active_windows"] += 1
                if last_weight is not None:
                    bucket["last_weight_values"].append(last_weight)
            for item in contribution:
                if not isinstance(item, dict):
                    continue
                asset = str(item.get("asset") or "").strip()
                if not asset:
                    continue
                bucket = asset_summary.setdefault(
                    asset,
                    {
                        "asset": asset,
                        "avg_weight_values": [],
                        "last_weight_values": [],
                        "active_windows": 0,
                        "return_contribution": 0.0,
                    },
                )
                contribution_value = self._finite_or_none(
                    item.get("return_contribution")
                )
                if contribution_value is None:
                    raise ValueError("WFA asset contribution is missing or non-finite")
                bucket["return_contribution"] += contribution_value

        summary_rows: List[Dict[str, Any]] = []
        for bucket in asset_summary.values():
            avg_weights = bucket.pop("avg_weight_values", [])
            last_weights = bucket.pop("last_weight_values", [])
            bucket["mean_avg_weight"] = self._finite_or_none(
                sum(avg_weights) / len(avg_weights) if avg_weights else None
            )
            bucket["mean_last_weight"] = self._finite_or_none(
                sum(last_weights) / len(last_weights) if last_weights else None
            )
            bucket["return_contribution"] = self._finite_or_none(
                bucket.get("return_contribution")
            )
            summary_rows.append(bucket)
        summary_rows.sort(
            key=lambda item: abs(
                self._required_record_number(item, "return_contribution")
            ),
            reverse=True,
        )
        return {
            "is_portfolio_wfa": any(
                len(item.get("weights", [])) > 1 for item in allocation_by_window
            ),
            "allocation_by_window": sorted(
                allocation_by_window,
                key=lambda item: int(item.get("window_id") or 0),
            ),
            "contribution_by_window": sorted(
                contribution_by_window,
                key=lambda item: int(item.get("window_id") or 0),
            ),
            "asset_summary": summary_rows,
        }

    def _select_wfa_sidecar_path(self, candidates: List[Path], wfa_path: Path) -> Optional[Path]:
        stem = wfa_path.stem
        preferred_names = {f"{stem}_metadata.json"}
        if stem.endswith("_selected_optimum"):
            preferred_names.add(
                f"{stem[: -len('_selected_optimum')]}_metadata.json"
            )
        candidates.sort(key=lambda path: (path.name not in preferred_names, path.name))
        for candidate in candidates:
            loaded = self._load_json(candidate, {})
            if (
                isinstance(loaded, dict)
                and loaded
                and (
                    loaded.get("row_contract") == "selected_optimum_per_window"
                    or "windowing" in loaded
                    or "selection_constraints" in loaded
                )
            ):
                return candidate
        return None

    def _wfa_sidecar_metadata(
        self, run_id: str, wfa_path: Path
    ) -> Dict[str, Any]:
        candidate = self._select_wfa_sidecar_path(list(self._artifact_paths(run_id, "audit_sidecar")), wfa_path)
        if candidate is not None:
            return self._load_json(candidate, {})
        return {}

    def _wfa_windowing_metadata(
        self,
        df: pd.DataFrame,
        rows: List[Dict[str, Any]],
        metadata: Dict[str, Any],
    ) -> Dict[str, Any]:
        from_metadata = (
            metadata.get("windowing", {})
            if isinstance(metadata.get("windowing"), dict)
            else {}
        )
        if from_metadata:
            return {**from_metadata, "metadata_source": "sidecar_metadata"}

        def first_number(column: str) -> Optional[float]:
            if column not in df.columns:
                return None
            series = pd.to_numeric(df[column], errors="coerce").dropna()
            return float(series.iloc[0]) if not series.empty else None

        train_sizes: List[int] = []
        test_sizes: List[int] = []
        for row in rows:
            train_start = pd.to_datetime(row.get("train_start_date"), errors="coerce")
            train_end = pd.to_datetime(row.get("train_end_date"), errors="coerce")
            test_start = pd.to_datetime(row.get("test_start_date"), errors="coerce")
            test_end = pd.to_datetime(row.get("test_end_date"), errors="coerce")
            if pd.notna(train_start) and pd.notna(train_end):
                train_start_date = cast(Any, train_start).date()
                train_end_date = cast(Any, train_end).date()
                train_sizes.append(
                    max(1, int(np.busday_count(train_start_date, train_end_date)) + 1)
                )
            if pd.notna(test_start) and pd.notna(test_end):
                test_start_date = cast(Any, test_start).date()
                test_end_date = cast(Any, test_end).date()
                test_sizes.append(
                    max(1, int(np.busday_count(test_start_date, test_end_date)) + 1)
                )
        inferred_train = (
            int(round(float(np.median(train_sizes)))) if train_sizes else None
        )
        inferred_test = int(round(float(np.median(test_sizes)))) if test_sizes else None
        return {
            "size_mode": "unknown",
            "sizing_source": "artifact_dates",
            "metadata_source": "artifact_dates",
            "effective_train_size": first_number("effective_train_size")
            or inferred_train,
            "effective_test_size": first_number("effective_test_size") or inferred_test,
            "effective_step_size": first_number("effective_step_size"),
            "actual_window_count": len({row.get("window_id") for row in rows}),
            "auto_indicators": {},
        }

    def _wfa_selection_constraints_metadata(
        self,
        df: pd.DataFrame,
        rows: List[Dict[str, Any]],
        metadata: Dict[str, Any],
    ) -> Dict[str, Any]:
        from_metadata = (
            metadata.get("selection_constraints", {})
            if isinstance(metadata.get("selection_constraints"), dict)
            else {}
        )
        if from_metadata:
            return {**from_metadata, "metadata_source": "sidecar_metadata"}
        applied = any(bool(row.get("selection_constraints_applied")) for row in rows)
        pool_counts: List[float] = []
        total_counts: List[float] = []
        for row in rows:
            pool_count = self._finite_or_none(row.get("selection_pool_count"))
            if pool_count is not None:
                pool_counts.append(pool_count)
            total_count = self._finite_or_none(row.get("selection_pool_total_count"))
            if total_count is not None:
                total_counts.append(total_count)
        return {
            "enabled": applied,
            "metadata_source": "artifact_rows",
            "observed_min_pool_count": min(pool_counts) if pool_counts else None,
            "observed_max_total_count": max(total_counts) if total_counts else None,
        }

    def _wfa_candidate_budget_metadata(
        self,
        df: pd.DataFrame,
        rows: List[Dict[str, Any]],
        metadata: Dict[str, Any],
    ) -> Dict[str, Any]:
        fields = [
            "candidate_budget",
            "candidate_budget_applied",
            "candidate_budget_policy",
            "candidate_budget_method",
            "candidate_budget_seed",
            "candidate_count",
            "total_candidate_count",
        ]
        from_metadata = {key: metadata.get(key) for key in fields if key in metadata}
        if from_metadata:
            return {**from_metadata, "metadata_source": "sidecar_metadata"}

        def first_present(key: str) -> Any:
            for row in rows:
                value = row.get(key)
                if value is None:
                    continue
                if isinstance(value, float) and math.isnan(value):
                    continue
                if isinstance(value, str) and not value.strip():
                    continue
                return value
            return None

        candidate_count_values: List[float] = []
        total_candidate_count_values: List[float] = []
        for row in rows:
            candidate_count = self._finite_or_none(row.get("candidate_count"))
            if candidate_count is not None:
                candidate_count_values.append(candidate_count)
            total_candidate_count = self._finite_or_none(
                row.get("total_candidate_count")
            )
            if total_candidate_count is not None:
                total_candidate_count_values.append(total_candidate_count)
        applied_values = [
            self._optional_bool(row.get("candidate_budget_applied"))
            for row in rows
            if self._optional_bool(row.get("candidate_budget_applied")) is not None
        ]
        applied = any(value is True for value in applied_values)
        policy = first_present("candidate_budget_policy")
        method = first_present("candidate_budget_method")
        if not policy and (
            applied_values or candidate_count_values or total_candidate_count_values
        ):
            policy = "seeded_random_sample" if applied else "full_grid"
        if not method and policy:
            method = policy
        return {
            "candidate_budget": first_present("candidate_budget"),
            "candidate_budget_applied": applied if applied_values else None,
            "candidate_budget_policy": policy,
            "candidate_budget_method": method,
            "candidate_budget_seed": first_present("candidate_budget_seed"),
            "candidate_count": max(candidate_count_values)
            if candidate_count_values
            else None,
            "total_candidate_count": max(total_candidate_count_values)
            if total_candidate_count_values
            else None,
            "metadata_source": "artifact_rows",
        }

    def _wfa_dashboard_artifact_path(self, run_id: str) -> Optional[Path]:
        candidates = self._artifact_paths(run_id, "wfa_parquet")
        if not candidates:
            return None

        wfa_config = self._load_json(
            self._snapshot_path(run_id, "wfa_run.json"),
            {},
        )
        optimizer = (
            wfa_config.get("optimizer")
            if isinstance(wfa_config.get("optimizer"), dict)
            else {}
        )
        primary_objective = str(optimizer.get("primary_objective") or "").strip()
        if not primary_objective:
            raise ValueError(
                f"WFA run {run_id} is missing optimizer.primary_objective; "
                "the Dashboard artifact contract is incomplete"
            )
        for path in candidates:
            try:
                df = pd.read_parquet(io_path(path))
            except Exception as exc:
                raise ValueError(f"WFA artifact cannot be read: {path}") from exc
            if df.empty:
                meta = self._wfa_sidecar_metadata(run_id, path)
                outcomes = meta.get("selection_outcomes") or []
                if (outcomes and any(item.get("objective") == primary_objective for item in outcomes if isinstance(item, dict))
                    and self._artifact_paths(run_id, "wfa_candidate_diagnostics_parquet")
                    and all(isinstance(item, dict) and item.get("status") == "not_selected" and item.get("reason") in ("no_eligible_candidates", "no_rankable_candidates") for item in outcomes)):
                    return path
                continue
            if "wfa_row_type" in df.columns:
                row_type = df["wfa_row_type"].fillna("").astype(str)
                if (row_type == "selected_optimum").any():
                    if "objective" in df.columns:
                        objectives = {
                            str(value).strip()
                            for value in df.loc[
                                row_type == "selected_optimum", "objective"
                            ].dropna()
                            if str(value).strip()
                        }
                        if objectives == {primary_objective}:
                            return path
                continue
        raise ValueError(
            f"WFA run {run_id} has no selected_optimum artifact matching "
            f"optimizer.primary_objective={primary_objective!r}"
        )
