from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Any, Dict, Iterable, List, Optional, cast

import math
import json

import numpy as np
from validation_workflow._dense_kmeans import dense_kmeans_labels


def _float_or_none(value: Any) -> Optional[float]:
    try:
        parsed = float(value)
        return parsed if math.isfinite(parsed) else None
    except (TypeError, ValueError):
        return None


@dataclass(slots=True)
class ClusterRepresentative:
    cluster_id: int
    params: Dict[str, Any]
    score: Optional[float]
    size: int


CLUSTERING_METHOD_VERSION = "stable_onehot_minmax.v1"


class RobustSelector:
    """Cluster and summarize robust WFA candidates across windows."""

    def __init__(self, random_seed: int = 42) -> None:
        self.random_seed = random_seed

    def cluster_candidates(
        self,
        candidates: Iterable[Dict[str, Any]],
        *,
        representative_mode: str = "cluster_median",
        n_clusters: Optional[int] = None,
        score_key: str = "robust_score",
        metric_basis: str = "out_of_sample",
    ) -> Dict[str, Any]:
        rows = [
            dict(candidate) for candidate in candidates if isinstance(candidate, dict)
        ]
        if not rows:
            return {"clusters": [], "representatives": []}

        rows.sort(key=lambda row: (str(row.get("backtest_id") or row.get("candidate_key") or ""),
                                   json.dumps(row.get("params", {}), sort_keys=True, default=str)))
        param_keys = sorted(
            {key for row in rows for key in (row.get("params", {}) or {}).keys()}
        )
        if not param_keys:
            return {"clusters": [], "representatives": []}

        encoded = self._encode_candidates(rows, param_keys)
        cluster_count = n_clusters or self._default_cluster_count(len(rows))
        cluster_count = max(1, min(cluster_count, len(rows)))

        labels: np.ndarray
        if cluster_count == 1:
            labels = np.zeros(len(rows), dtype=int)
        else:
            labels = dense_kmeans_labels(encoded, cluster_count, self.random_seed)

        grouped: Dict[int, List[Dict[str, Any]]] = defaultdict(list)
        for label, row in zip(labels.tolist(), rows):
            grouped[label].append(row)

        cluster_summaries: List[Dict[str, Any]] = []
        representatives: List[Dict[str, Any]] = []
        for cluster_id, cluster_rows in sorted(grouped.items()):
            representative = self._select_representative(
                cluster_rows, representative_mode, score_key
            )
            cluster_summary = self._build_cluster_summary(
                cluster_id, cluster_rows, representative, metric_basis
            )
            cluster_summaries.append(cluster_summary)
            representatives.append(
                {
                    "cluster_id": cluster_id,
                    "params": representative.get("params", {}),
                    "score": _float_or_none(representative.get(score_key)),
                    "size": len(cluster_rows),
                }
            )

        return {
            "clusters": cluster_summaries,
            "representatives": representatives,
            "param_keys": param_keys,
        }

    def _build_cluster_summary(
        self,
        cluster_id: int,
        rows: List[Dict[str, Any]],
        representative: Dict[str, Any],
        metric_basis: str = "out_of_sample",
    ) -> Dict[str, Any]:
        def mean_for(key: str) -> Optional[float]:
            values = [_float_or_none(row.get(key)) for row in rows]
            numeric = [value for value in values if value is not None]
            if not numeric:
                return None
            return float(sum(numeric) / len(numeric))

        def std_for(key: str) -> Optional[float]:
            values = [_float_or_none(row.get(key)) for row in rows]
            numeric = [value for value in values if value is not None]
            if len(numeric) < 2:
                return 0.0 if numeric else None
            return float(np.std(np.array(numeric, dtype=float)))

        mean_oos_sharpe = mean_for("mean_oos_sharpe")
        if mean_oos_sharpe is None:
            mean_oos_sharpe = mean_for("oos_sharpe")
        mean_oos_calmar = mean_for("mean_oos_calmar")
        if mean_oos_calmar is None:
            mean_oos_calmar = mean_for("oos_calmar")
        stability_std = std_for("mean_oos_sharpe")
        if stability_std is None:
            stability_std = std_for("oos_sharpe")

        summary = {
            "cluster_id": cluster_id,
            "size": len(rows),
            "representative_params": representative.get("params", {}),
            "representative_combo_label": representative.get("label"),
            "mean_oos_sharpe": mean_oos_sharpe,
            "mean_oos_calmar": mean_oos_calmar,
            "mean_profit_factor": mean_for("profit_factor"),
            "mean_win_rate": mean_for("win_rate"),
            "mean_oos_is_ratio": mean_for("oos_is_ratio"),
            "stability_std": stability_std,
            "rows": rows,
            "metric_basis": metric_basis,
        }
        if metric_basis == "in_sample":
            summary.update(mean_sharpe=mean_for("sharpe"), mean_calmar=mean_for("calmar"),
                           stability_std=std_for("sharpe"), mean_oos_sharpe=None,
                           mean_oos_calmar=None, mean_oos_is_ratio=None)
        return summary

    def _select_representative(
        self,
        rows: List[Dict[str, Any]],
        representative_mode: str,
        score_key: str = "robust_score",
    ) -> Dict[str, Any]:
        if representative_mode == "cluster_center":
            ranked = sorted(
                rows,
                key=lambda row: cast(float, (_float_or_none(row.get(score_key)) if _float_or_none(row.get(score_key)) is not None else float("-inf"))),
                reverse=True,
            )
            return ranked[0]

        params_list = [row.get("params", {}) for row in rows]
        median_params: Dict[str, Any] = {}
        for key in sorted({k for params in params_list for k in params.keys()}):
            values = [params.get(key) for params in params_list if key in params]
            numeric = []
            all_numeric = True
            for value in values:
                try:
                    numeric.append(float(value))
                except (TypeError, ValueError):
                    all_numeric = False
                    break
            if all_numeric and numeric:
                median_params[key] = float(np.median(np.array(numeric, dtype=float)))
            elif values:
                median_params[key] = values[len(values) // 2]

        def distance(row: Dict[str, Any]) -> float:
            params = row.get("params", {})
            total = 0.0
            for key, median_value in median_params.items():
                value = params.get(key)
                try:
                    total += abs(float(value) - float(median_value))
                except (TypeError, ValueError):
                    total += 0.0 if value == median_value else 1.0
            return total

        ranked = sorted(
            rows,
            key=lambda row: (
                distance(row),
                -cast(float, (_float_or_none(row.get(score_key)) if _float_or_none(row.get(score_key)) is not None else float("-inf"))),
            ),
        )
        return ranked[0]

    @staticmethod
    def _encode_candidates(rows: List[Dict[str, Any]], param_keys: List[str]) -> np.ndarray:
        columns = []
        for key in param_keys:
            values = [(row.get("params") or {}).get(key) for row in rows]
            numeric = [float(cast(float, v)) for v in values if type(v) in (int, float) and math.isfinite(cast(float, v))]
            low, high = (min(numeric), max(numeric)) if numeric else (0.0, 0.0)
            if numeric:
                scale = max(abs(low), abs(high), 1.0)
                span = high / scale - low / scale
                columns.append([((float(cast(float, v)) / scale - low / scale) / span if span else 0.0)
                                if type(v) in (int, float) and math.isfinite(cast(float, v)) else 0.0 for v in values])
            categories = sorted({json.dumps(v, sort_keys=True, ensure_ascii=False)
                                 for v in values if isinstance(v, (str, bool))})
            for category in categories:
                columns.append([float(isinstance(v, (str, bool)) and
                                      json.dumps(v, sort_keys=True, ensure_ascii=False) == category) for v in values])
            columns.append([float(v is None or (type(v) in (int, float) and not math.isfinite(cast(float, v))) or
                                  not isinstance(v, (str, bool, int, float))) for v in values])
        return np.asarray(columns, dtype=float).T

    @staticmethod
    def _default_cluster_count(size: int) -> int:
        if size <= 3:
            return 1
        if size <= 8:
            return 2
        return min(5, max(2, int(round(size**0.5))))
