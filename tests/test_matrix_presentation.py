from app.api.matrix_presentation import normalize_matrix_metrics

def test_cash_aliases_preserve_native_values_and_parameters():
    row = {"Sharpe": 1.2, "Total_return": 0.3, "Annualized_return (CAGR)": 0.1, "semantic_combo": {"a": 10, "b": 20}}
    payload = {"rows": [row], "shortlist_rows": [], "param_axes": ["a", "b"]}
    result = normalize_matrix_metrics(payload)
    assert result["rows"][0]["sharpe"] == row["Sharpe"]
    assert result["rows"][0]["total_return"] == row["Total_return"]
    assert result["rows"][0]["cagr"] == row["Annualized_return (CAGR)"]
    assert result["rows"][0]["params"] == row["semantic_combo"]
    assert result["rows"][0]["Sharpe"] == 1.2
    assert result["param_axes"] == ["a", "b"]
    assert "sharpe" not in row

def test_missing_scores_and_existing_display_values_are_preserved():
    result = normalize_matrix_metrics({"rows": [{"sharpe": None, "Sharpe": 9, "robust_score": None}], "shortlist_rows": []})
    assert result["rows"][0]["sharpe"] is None
    assert result["rows"][0]["robust_score"] is None
    assert result["shortlist_rows"] == []
