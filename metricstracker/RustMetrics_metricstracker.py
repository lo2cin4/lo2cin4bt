"""Thin transport adapter for the canonical Rust metrics kernel."""

from __future__ import annotations

from typing import Any, Dict, Optional, Sequence

import numpy as np
import pandas as pd

from runtime_transport.rust_core_bridge import run_metrics_batch_via_cli


def compute_metrics_for_frame(
    frame: pd.DataFrame,
    *,
    time_unit: int,
    risk_free_rate: float,
    backtest_id: str,
    benchmark_equity: Optional[Sequence[float]] = None,
) -> Dict[str, Any]:
    if not isinstance(frame, pd.DataFrame) or frame.empty:
        return {}
    if "Equity_value" not in frame.columns:
        raise ValueError("Rust metrics frame requires Equity_value")
    if "Session_label" not in frame.columns:
        raise ValueError("Rust metrics frame requires canonical Session_label")
    equity = pd.to_numeric(frame["Equity_value"], errors="coerce").to_numpy(
        dtype=np.float64
    )
    if not np.isfinite(equity).all() or (equity <= 0.0).any():
        raise ValueError("Rust metrics Equity_value must be finite and positive")
    if benchmark_equity is None:
        benchmark = equity
    else:
        benchmark = np.asarray(list(benchmark_equity), dtype=np.float64)
        if len(benchmark) != len(equity):
            raise ValueError("Rust metrics benchmark length must match Equity_value")
        if not np.isfinite(benchmark).all() or (benchmark <= 0.0).any():
            raise ValueError("Rust metrics benchmark must be finite and positive")
    session_labels = frame["Session_label"].astype(str).tolist()

    def optional(name: str) -> list[float | None]:
        values = pd.to_numeric(
            frame.get(name, pd.Series(np.nan, index=frame.index)), errors="coerce"
        ).to_numpy(dtype=np.float64)
        return [float(value) if np.isfinite(value) else None for value in values]

    summary = run_metrics_batch_via_cli(
        {
            "time_unit": int(time_unit),
            "risk_free_rate": float(risk_free_rate),
            "backtest_ids": [str(backtest_id)],
            "equity": [float(value) for value in equity],
            "bah_equity": [float(value) for value in benchmark],
            "session_labels": session_labels,
            "trade_actions": optional("Trade_action"),
            "trade_returns": optional("Trade_return"),
            "position_size": optional("Position_size"),
            "group_start": [0],
            "group_end": [len(equity)],
        },
        timeout=60,
    )
    rows = summary.get("metrics")
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], dict):
        raise RuntimeError("Rust metrics batch returned an invalid metrics contract")
    result = {
        key: (float("nan") if value is None else value)
        for key, value in rows[0].items()
    }
    if benchmark_equity is None:
        for key in list(result):
            if key.startswith("BAH_") or key in {
                "Information_ratio",
                "Alpha",
                "Beta",
                "Excess_return",
            }:
                result.pop(key, None)
    result["Benchmark_available"] = benchmark_equity is not None
    annualization = summary.get("annualization")
    if not isinstance(annualization, dict):
        raise RuntimeError("Rust metrics batch returned no annualization contract")
    result["Annualization"] = annualization
    return result
