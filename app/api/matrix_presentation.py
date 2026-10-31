"""Presentation aliases for saved metrics; no financial calculations."""
import copy


def normalize_matrix_metrics(payload):
    result = copy.deepcopy(payload)
    aliases = {"sharpe": "Sharpe", "sortino": "Sortino", "total_return": "Total_return", "cagr": "Annualized_return (CAGR)",
        "calmar": "Calmar", "max_drawdown": "Max_drawdown", "profit_factor": "Profit_factor",
        "win_rate": "Win_rate", "trade_count": "Trade_count", "exposure_time": "Exposure_time"}
    for group in ("rows", "shortlist_rows"):
        for row in result.get(group, []):
            for key, native in aliases.items():
                if key not in row and native in row:
                    row[key] = row[native]
            if "params" not in row and isinstance(row.get("semantic_combo"), dict):
                row["params"] = copy.deepcopy(row["semantic_combo"])
    return result
