from dataclasses import dataclass
from types import SimpleNamespace

import pytest

import validation_workflow.UnifiedPortfolioWFARunner_validation_workflow as mod


@dataclass
class Record:
    value: int = 1


@pytest.mark.parametrize("wrong_hash", [False, True])
def test_cash_train_reuses_each_candidate_request_and_rejects_wrong_hash(
    monkeypatch, tmp_path, wrong_hash
):
    runner = object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = tmp_path
    runner.market_data_bundle = object()
    runner._cash_train_batches = []
    candidates = [{"candidate_id": f"candidate-{n}", "params": {"period": n}} for n in (5, 10)]
    built = []

    def request(candidate, **kwargs):
        key = f"{candidate['candidate_id']}:{kwargs['evaluation_start']}"
        built.append(key)
        return {"request_hash": key, "params": dict(candidate["params"])}

    def config(candidate, **kwargs):
        prepared = kwargs["prepared_request"]
        assert prepared["params"] == candidate["params"]
        return {"strategy_id": candidate["candidate_id"], "request_hash": prepared["request_hash"]}

    monkeypatch.setattr(runner, "_candidate_engine_request", request)
    monkeypatch.setattr(runner, "_candidate_engine_config", config)
    monkeypatch.setattr(runner, "_rust_batch_chunk_size", lambda **_: 2)
    monkeypatch.setattr(mod, "preflight_execution_capability", lambda *a, **kw: None)
    monkeypatch.setattr(runner, "_cash_train_item", lambda c, child, size: {"candidate": c, "cash_child": child})

    class Bridge:
        def try_run_rust_matrix_batch(self, **kwargs):
            # A bridge may mutate its input; retained expected requests must not change.
            kwargs["engine_request"]["request_hash"] = "mutated"
            children = []
            for variant in kwargs["variants"]:
                children.append({"engine_request_hash": "wrong" if wrong_hash else variant["config"]["request_hash"],
                                 "cash_performance": {}, "cash_native_validation": {},
                                 "cash_ledger_result": Record(), "cash_valuation_result": Record()})
            return children, [{} for _ in children], []

    monkeypatch.setattr(mod, "UnifiedBacktestRunnerBacktester", Bridge)
    def run_window(window):
        return runner._run_cash_train_candidates(candidates, {}, 10, 1, window, window)

    if wrong_hash:
        with pytest.raises(ValueError, match="train request identity differs"):
            run_window("window-a")
    else:
        first, _ = run_window("window-a")
        second, _ = run_window("window-b")
        assert [x["cash_child"]["native_request"]["request_hash"] for x in first] == ["candidate-5:window-a", "candidate-10:window-a"]
        assert [x["cash_child"]["native_request"]["request_hash"] for x in second] == ["candidate-5:window-b", "candidate-10:window-b"]
        assert built == ["candidate-5:window-a", "candidate-10:window-a", "candidate-5:window-b", "candidate-10:window-b"]


@pytest.mark.parametrize("wrong_hash", [False, True])
def test_cash_oos_reuses_candidate_requests_and_rejects_wrong_hash(monkeypatch, tmp_path, wrong_hash):
    runner = object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = tmp_path
    runner.market_data_bundle = object()
    candidates = [{"candidate_id": f"cash:walk_forward_analysis:period_{n}", "params": {"period": n}} for n in (5, 10)]
    built = []

    def request(candidate, **kwargs):
        key = f"{candidate['candidate_id']}:{kwargs['evaluation_start']}"
        built.append(key)
        return {"request_hash": key, "simulation": {"cash_quantity_capability": {}}, "params": dict(candidate["params"])}

    def config(candidate, **kwargs):
        prepared = kwargs["prepared_request"]
        assert prepared["params"] == candidate["params"]
        return {"strategy_id": candidate["candidate_id"], "request_hash": prepared["request_hash"]}

    monkeypatch.setattr(runner, "_candidate_engine_request", request)
    monkeypatch.setattr(runner, "_candidate_engine_config", config)
    monkeypatch.setattr(runner, "_rust_batch_chunk_size", lambda **_: 2)
    monkeypatch.setattr(runner, "_cash_result_adapter", lambda child: SimpleNamespace(cash_child=child))

    class Bridge:
        def try_run_rust_matrix_batch(self, **kwargs):
            kwargs["engine_request"]["request_hash"] = "mutated"
            children = [{"engine_request_hash": "wrong" if wrong_hash else v["config"]["request_hash"]} for v in kwargs["variants"]]
            return children, [], []

    monkeypatch.setattr(mod, "UnifiedBacktestRunnerBacktester", Bridge)
    def run_window(window):
        return runner._run_candidates_with_rust(candidates=candidates, market_data={}, run_id_base="test",
            run_scope="validation_test_window", evaluation_start=window, evaluation_end=window)

    if wrong_hash:
        with pytest.raises(ValueError, match="OOS request identity differs"):
            run_window("window-a")
    else:
        first, second = run_window("window-a"), run_window("window-b")
        assert [x.cash_child["native_request"]["request_hash"] for x in first] == [c["candidate_id"] + ":window-a" for c in candidates]
        assert [x.cash_child["native_request"]["request_hash"] for x in second] == [c["candidate_id"] + ":window-b" for c in candidates]
        assert built == [c["candidate_id"] + ":" + w for w in ("window-a", "window-b") for c in candidates]


def test_summary_uses_prepared_requests_without_rebinding(monkeypatch, tmp_path):
    runner = object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = tmp_path
    runner.market_data_bundle = object()
    runner.oos_artifact_owner_resolver = lambda request: {"managed_root": str(tmp_path), "run_id": request["request_hash"]}
    runner._native_train_batches = []
    candidates = [{"candidate_id": f"test:walk_forward_analysis:p_{n}", "params": {"p": n}} for n in (1, 2)]
    requests = [{"request_hash": str(n), "simulation": {"perpetual_execution_spec": {}}} for n in (1, 2)]
    monkeypatch.setattr(runner, "_candidate_engine_request", lambda *a, **k: pytest.fail("request rebound"))
    monkeypatch.setattr(runner, "_candidate_engine_config", lambda c, **k: {"hash": k["prepared_request"]["request_hash"]})
    monkeypatch.setattr(runner, "_rust_batch_chunk_size", lambda **k: 2)
    monkeypatch.setattr(runner, "_register_candidate_artifact_index", lambda *a, **k: None)
    monkeypatch.setattr(mod, "preflight_execution_capability", lambda *a, **k: None)
    class Bridge:
        def try_run_rust_matrix_batch(self, **kw):
            assert kw["engine_request"]["request_hash"] == "1"
            assert [v["config"]["hash"] for v in kw["variants"]] == ["1", "2"]
            return [], [{"strategy_id": v["candidate_id"], "result_materialization": "summary_only", "_native_replay_batch": {}} for v in kw["variants"]], []
    monkeypatch.setattr(mod, "UnifiedBacktestRunnerBacktester", Bridge)
    rows = runner._run_candidate_summaries_with_rust(candidates=candidates, market_data={}, run_id_base="x", run_scope="validation_train_window", evaluation_start=1, evaluation_end=2, prepared_requests=requests)
    assert len(rows) == 2 and rows[0]["linked_backtest_run_id"] == "1"


def test_same_is_winner_materialized_once_and_oos_configs_isolated(monkeypatch):
    import pandas as pd
    runner = object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.workflow_id = "walk_forward_analysis"
    runner.objectives = ["sharpe", "calmar"]
    runner.selection_constraints = {"enabled": False}
    runner.wfa_config = {}
    for attr, value in {"_warmup_projection_evidence": [], "_derived_bar_cache_evidence": [], "_last_windowing_metadata": {}, "_evaluation_interval_metadata": {}, "_metrics_annualization": {}, "_candidate_artifact_indexes": [], "_native_train_batches": [], "_cash_train_batches": [], "source_context": {}}.items():
        setattr(runner, attr, value)
    runner.market_data_bundle = SimpleNamespace(bundle_id="b", content_hash="h", manifest_path="m")
    candidate = {"candidate_id": "test:walk_forward_analysis:p_1", "params": {"p": 1}, "config": {}}
    window = {"train_start": 1, "train_end": 1, "test_start": 2, "test_end": 2}
    monkeypatch.setattr(runner, "_windows", lambda: [window])
    monkeypatch.setattr(runner, "_candidate_configs", lambda: [candidate])
    monkeypatch.setattr(runner, "_candidate_budget_metadata", lambda *a: {})
    monkeypatch.setattr(runner, "_required_warmup_sessions", lambda _: {"required_execution_sessions": 0})
    monkeypatch.setattr(runner, "_slice_market_data", lambda *a, **k: {"close": pd.DataFrame({"x": [1]})})
    monkeypatch.setattr(runner, "_evaluation_decision_bar_count", lambda *a: 1)
    child = {"native_request": {"request_hash": "train-hash"}}
    monkeypatch.setattr(runner, "_run_train_candidates", lambda **k: ([{"candidate": candidate, "metrics": {"sharpe": 2, "calmar": 3}, "viability": {"passed": True}, "cash_child": child}], "mock"))
    monkeypatch.setattr(runner, "_candidate_row", lambda **k: {})
    calls = []
    def adapter(value):
        calls.append(value)
        return SimpleNamespace(equity_curve=pd.DataFrame({"v": [1]}), validation_report={}, config={"nested": {}})
    monkeypatch.setattr(runner, "_cash_result_adapter", adapter)
    raw_oos = SimpleNamespace(strategy_id=candidate["candidate_id"], config={"strategy_id": candidate["candidate_id"], "metadata": {}}, equity_curve=pd.DataFrame({"v": [1]}))
    oos_calls = []
    monkeypatch.setattr(runner, "_run_candidates_with_rust", lambda **k: (oos_calls.append(k) or [raw_oos]))
    monkeypatch.setattr(runner, "_candidate_engine_request", lambda *a, **k: {})
    monkeypatch.setattr(runner, "_effective_context_route_supported", lambda _: False)
    monkeypatch.setattr(runner, "_metrics", lambda *a, **k: {})
    monkeypatch.setattr(runner, "_selected_row", lambda **k: {})
    monkeypatch.setattr(runner, "_portfolio_snapshot", lambda _: {})
    result = runner.run()
    assert calls == [child] and len(oos_calls) == 1
    left, right = [row["oos_result"] for row in result.window_backtests]
    assert left.config is not right.config and left.config["metadata"]["wfa_objective"] == "sharpe" and right.config["metadata"]["wfa_objective"] == "calmar"
    assert raw_oos.config["metadata"] == {}


def test_train_summary_passes_original_prepared_requests(monkeypatch):
    runner = object.__new__(mod.UnifiedPortfolioWFARunner)
    runner.artifact_output_dir = None
    candidates = [{"candidate_id": "test:walk_forward_analysis:p_1"}]
    requests = [{"request_hash": "bound", "simulation": {}}]
    monkeypatch.setattr(runner, "_effective_context_requests_for_candidates", lambda **k: (requests, False))
    monkeypatch.setattr(mod, "preflight_execution_capability", lambda *a, **k: SimpleNamespace(result_materialization="summary_only"))
    def summary(**kwargs):
        assert kwargs["prepared_requests"] is requests
        return [{"accounting_fast_path": "mock"}]
    monkeypatch.setattr(runner, "_run_candidate_summaries_with_rust", summary)
    monkeypatch.setattr(runner, "_compact_train_item", lambda **k: {"candidate": k["candidate"]})
    items, backend = runner._run_train_candidates(candidates=candidates, train_data={}, train_size=1, window_id=1, evaluation_start=1, evaluation_end=2)
    assert backend == "mock" and items[0]["_wfa_train_request_hash"] == "bound"
