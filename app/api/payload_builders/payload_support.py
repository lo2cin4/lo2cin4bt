from __future__ import annotations

from typing import Any, Dict


CATEGORY_MAP: Dict[str, Dict[str, Any]] = {
    "top_20_sharpe": {"label": "Top 20 Sharpe", "key": "sharpe", "ascending": False},
    "top_20_return": {
        "label": "Top 20 Return",
        "key": "total_return",
        "ascending": False,
    },
    "top_20_cagr": {"label": "Top 20 CAGR", "key": "cagr", "ascending": False},
    "top_20_calmar": {"label": "Top 20 Calmar", "key": "calmar", "ascending": False},
    "top_20_sortino": {"label": "Top 20 Sortino", "key": "sortino", "ascending": False},
    "top_20_recovery_factor": {
        "label": "Top 20 Recovery Factor",
        "key": "recovery_factor",
        "ascending": False,
    },
    "top_20_information_ratio": {
        "label": "Top 20 Information Ratio",
        "key": "information_ratio",
        "ascending": False,
    },
    "top_20_profit_factor": {
        "label": "Top 20 Profit Factor",
        "key": "profit_factor",
        "ascending": False,
    },
    "top_20_lowest_mdd": {
        "label": "Top 20 Lowest MDD",
        "key": "max_drawdown",
        "ascending": False,
    },
    "top_20_excess_return": {
        "label": "Top 20 Excess Return",
        "key": "excess_return",
        "ascending": False,
    },
}

METRICS_OVERVIEW_MAX_POINTS = 240
PARAMETER_HEATMAP_SCHEMA_VERSION = "3.8"
WFA_DASHBOARD_SCHEMA_VERSION = "3.8"
BACKTEST_DETAIL_SCHEMA_VERSION = "1.20"
AI_READABLE_OUTPUT_SCHEMA_VERSION = "1.0"
AI_REVIEW_NUMERIC_FIELD_LIMIT = 5000
AI_REVIEW_LIST_SAMPLE_LIMIT = 5
AI_REVIEW_ARTIFACT_PROFILE_LIMIT_PER_TYPE = 3

METRIC_KEY_MAP: Dict[str, str] = {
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
    "bah_cagr": "BAH_Annualized_return (CAGR)",
    "bah_sharpe": "BAH_Sharpe",
    "bah_calmar": "BAH_Calmar",
    "bah_max_drawdown": "BAH_Max_drawdown",
}

__all__ = [name for name in globals() if not name.startswith("__")]
