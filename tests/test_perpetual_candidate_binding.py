"""Every parameter candidate owns its unchanged model and exact account identity."""
import copy
import json
from pathlib import Path

import pytest

from backtester.EngineRequest_backtester import build_engine_request, engine_request_hash
from backtester.PerpetualConfig_backtester import authoring_model, validate_request_binding
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester


@pytest.mark.parametrize('symbol', ['BTCUSDT', 'ETHUSDT'])
def test_matrix_candidates_rebind_owner_without_changing_financial_model(symbol):
    root = Path(__file__).resolve().parents[1]
    config = json.loads((root / 'tests/fixtures/perpetual/strategy-run-config-binding.json').read_text())
    config['universe']['symbols'] = [symbol]
    config['platform']['workflow_id'] = 'parameter_matrix'
    config['data'].pop('evaluation_window')
    config['parameter_domains'] = {'period': {'type': 'range', 'start': 20, 'end': 50, 'step': 30}}
    next(field for field in config['computed_fields'] if field['op'] == 'indicator.sma')['period'] = {'param_ref': 'period'}
    request = build_engine_request(config, request_id='matrix-parent')
    original = copy.deepcopy(request)
    variants = [{'config': {'resolved_params': {'period': period}}} for period in (20, 50)]
    runner = UnifiedBacktestRunnerBacktester()
    derived = runner._resolved_engine_requests_for_variants(engine_request=request, variants=variants)
    assert len({row['strategy']['strategy_id'] for row in derived}) == 2
    for row, period in zip(derived, (20, 50), strict=True):
        validate_request_binding(row)
        identity = row['simulation']['perpetual_execution_spec']['account']['identity']
        assert identity['execution_id'] == row['request_id']
        assert identity['candidate_id'] == identity['strategy_id'] == row['strategy']['strategy_id']
        assert identity['instrument'] == symbol
        assert authoring_model(row['simulation']['perpetual_execution_spec']) == config['simulation']['perpetual_execution_config']
        assert row['request_hash'] == engine_request_hash(row)
        assert row['workflow']['resolved_parameters'] == {'period': period}
    assert request == original


@pytest.mark.parametrize('field', ['candidate_id', 'instrument', 'initial_wallet'])
def test_candidate_binding_never_repairs_a_forged_parent_request(field):
    root = Path(__file__).resolve().parents[1]
    config = json.loads((root / 'tests/fixtures/perpetual/strategy-run-config-binding.json').read_text())
    request = build_engine_request(config, request_id='parent')
    account = request['simulation']['perpetual_execution_spec']['account']
    if field == 'initial_wallet':
        account[field] = '100000000001'
    else:
        account['identity'][field] = 'FORGED'
    before = copy.deepcopy(request)
    variants = [{'config': {'resolved_params': {'period': 20}}}]
    original_variants = copy.deepcopy(variants)
    with pytest.raises(ValueError, match='perpetual_request'):
        UnifiedBacktestRunnerBacktester()._resolved_engine_requests_for_variants(
            engine_request=request, variants=variants)
    assert request == before
    assert variants == original_variants
