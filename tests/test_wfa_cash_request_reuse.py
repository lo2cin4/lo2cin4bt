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
