"""Fixed selector outputs from the accepted scikit-learn reference cases."""

from validation_workflow.RobustSelector_validation_workflow import RobustSelector


def test_saved_cluster_reference_cases():
    mixed = [
        {"backtest_id": str(i), "params": {"n": n, "day": day}, "robust_score": float(i)}
        for i, (n, day) in enumerate(
            [(1, "mon"), (2, "fri"), (None, "mon"), (4, "sun"), (float("nan"), "fri"), (6, None)]
        )
    ]
    single = [dict(params={"x": i}, sharpe=score, robust_score=score) for i, score in enumerate([0.0, -1.0])]
    duplicate = [
        {"backtest_id": str(i), "params": {"x": x}, "robust_score": float(i)}
        for i, x in enumerate([0, 0, 1, 1, 2, 2])
    ]
    selector = RobustSelector()
    result = selector.cluster_candidates(mixed, n_clusters=2)
    assert [(c["cluster_id"], [r["backtest_id"] for r in c["rows"]]) for c in result["clusters"]] == [
        (0, ["0", "2", "4"]), (1, ["1", "3", "5"])
    ]
    assert result["representatives"] == [
        {"cluster_id": 0, "params": {"n": None, "day": "mon"}, "score": 2.0, "size": 3},
        {"cluster_id": 1, "params": {"n": 4, "day": "sun"}, "score": 3.0, "size": 3},
    ]
    result = selector.cluster_candidates(single, n_clusters=1, score_key="sharpe", metric_basis="in_sample")
    assert [(c["cluster_id"], [r["params"] for r in c["rows"]]) for c in result["clusters"]] == [
        (0, [{"x": 0}, {"x": 1}])
    ]
    assert result["representatives"] == [{"cluster_id": 0, "params": {"x": 0}, "score": 0.0, "size": 2}]
    result = selector.cluster_candidates(duplicate, n_clusters=4)
    assert [(c["cluster_id"], [r["backtest_id"] for r in c["rows"]]) for c in result["clusters"]] == [
        (0, ["2", "3"]), (1, ["4", "5"]), (2, ["0", "1"])
    ]
    assert result["representatives"] == [
        {"cluster_id": 0, "params": {"x": 1}, "score": 3.0, "size": 2},
        {"cluster_id": 1, "params": {"x": 2}, "score": 5.0, "size": 2},
        {"cluster_id": 2, "params": {"x": 0}, "score": 1.0, "size": 2},
    ]
