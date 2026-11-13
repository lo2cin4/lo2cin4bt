import json
from pathlib import Path

from backtester.EngineRequest_backtester import build_engine_request
from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability, validate_validation_input_capability
from validation_workflow.ConfigLoader_validation_workflow import ConfigLoader
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner

ROOT = Path(__file__).resolve().parents[1]
EXAMPLES = ROOT / 'backtester/contracts/strategy/examples'
CASES = {
    'wfa-run-qqq-yfinance-daily-sma-cross-example.json': 20,
    'wfa-run-btcusdt-binance-1m-sma-wide-matrix-example.json': 9,
    'wfa-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-example.json': 2,
    'wfa-run-btcusdt-binance-monthly-nth-weekday-same-session-example.json': 28,
    'wfa-run-spy-qqq-yfinance-monthly-pair-spread-example.json': 3,
    'wfa-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json': 3,
}

def test_wfa_search_domains_load_expand_and_pass_capability_preflight():
    for folder in (ROOT / 'workspace/wfa', EXAMPLES):
        for name, expected in CASES.items():
            path = folder / name
            raw = json.loads(path.read_text(encoding='utf8'))
            if folder == EXAMPLES:
                assert not raw['strategy_run_path'].startswith('workspace/')
            loader = ConfigLoader()
            packet = loader.load_config(str(path))
            assert packet is not None, (path, loader.last_error)
            strategy = packet.backtester_config['strategy_run_config']
            runner = object.__new__(UnifiedPortfolioWFARunner)
            runner.strategy_config = strategy
            runner.workflow_id = packet.wfa_config['workflow_id']
            runner.source_context = packet.source_context
            candidates = runner._candidate_configs()
            assert len(candidates) == expected, path
            request = build_engine_request(strategy, run_scope='single')
            validate_validation_input_capability(request)
            for candidate in candidates:
                params = candidate['params']
                if 'short_ma' in params:
                    assert params['short_ma'] < params['long_ma']
                request = build_engine_request(candidate['config'], request_id=candidate['candidate_id'], run_scope='validation_train_window', resolved_parameters=params, window={'history_start':'2022-01-01','start':'2022-02-01','end':'2022-06-01'})
                preflight_execution_capability(request, candidate_count=expected, direct_artifacts_enabled=True)
            if 'pair-spread' in name:
                weights = [c['config']['fill_model']['actions'][0]['weights'] for c in candidates]
                assert weights == [{'SPY': v, 'QQQ': -v} for v in (.5, .75, 1)]
                assert all(sum(abs(v) for v in w.values()) <= strategy['risk']['max_gross_exposure'] for w in weights)
            if 'yearly-rebalance' in name:
                weights = [c['config']['allocation']['weights'] for c in candidates]
                assert all(abs(sum(w.values()) - 1) < 1e-12 for w in weights)
def test_wfa_search_wrapper_parity_and_normal_matrix_unchanged():
    from backtester.StrategyRunConfig_backtester import expand_parameter_combinations
    for name in CASES:
        workspace = json.loads((ROOT / 'workspace/wfa' / name).read_text(encoding='utf8'))
        bundled = json.loads((EXAMPLES / name).read_text(encoding='utf8'))
        workspace.pop('strategy_run_path'); bundled.pop('strategy_run_path')
        assert workspace == bundled, name
    name = 'strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json'
    for path in (ROOT / 'workspace/runs' / name, EXAMPLES / name):
        raw = json.loads(path.read_text(encoding='utf8'))
        assert len(expand_parameter_combinations(raw['parameter_domains'])) == 110
    fixed = json.loads((EXAMPLES / 'wfa-support/btc-coinbase-monthly-week1-wednesday.json').read_text(encoding='utf8'))
    search = json.loads((EXAMPLES / 'wfa-support/btc-coinbase-monthly-28-candidates.json').read_text(encoding='utf8'))
    assert all(fixed[k] == search[k] for k in fixed if k not in ('parameter_domains', 'metadata'))
