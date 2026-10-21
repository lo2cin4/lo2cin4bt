import json
from pathlib import Path

from backtester.EngineRequest_backtester import build_engine_request, strategy_run_from_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester


def test_two_cash_candidates_keep_original_domain_and_separate_request_identity():
    path = Path(__file__).parents[1] / "backtester/contracts/strategy/examples/strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json"
    config = json.loads(path.read_text())
    config["combo_limits"]["execution_selection"] = [
        {"month_week": 1, "weekday": "monday"},
        {"month_week": 1, "weekday": "tuesday"},
    ]
    normalized = normalize_strategy_run_config(config)
    base = build_engine_request(normalized)
    admission = preflight_execution_capability(base)
    assert admission.candidate_count == 2
    assert admission.result_materialization == "full"
    runner = UnifiedBacktestRunnerBacktester()
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=runner._portfolio_config_from_normalized(normalized), raw_config=normalized
    )
    requests = runner._resolved_engine_requests_for_variants(engine_request=base, variants=variants)
    assert len(requests) == 2
    assert len({request["request_hash"] for request in requests}) == 2
    assert len({request["strategy"]["strategy_id"] for request in requests}) == 2
    for request in requests:
        reconstructed = strategy_run_from_engine_request(request)
        assert reconstructed["parameter_domains"] == normalized["parameter_domains"]
        assert request["workflow"]["workflow_id"] == "parameter_matrix"
        assert request["workflow"]["run_scope"] == "single"
        assert request["workflow"]["combo_guard"]["domain_count"] == 28
        assert request["simulation"]["account"]["starting_balance"] == 1000
