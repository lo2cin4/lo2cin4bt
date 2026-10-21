"""Saved executable decisions must describe completed runs without legacy exits."""
import json
from pathlib import Path

import pytest

from app.api.metrics_contract_payload import MetricsContractPayloadService
from app.api.payloads import AppPayloadService
from app.runtime.registry import AppRegistry


@pytest.mark.parametrize('zero', ['no_action', 'flat'])
@pytest.mark.parametrize('field', ['decision', 'custom_signal'])
def test_both_summary_consumers_use_saved_generic_decisions(tmp_path, zero, field):
    config = json.loads((Path(__file__).parent / 'fixtures/perpetual/strategy-run-config-binding.json').read_text())
    config['computed_fields'][-1]['name'] = field
    config['signals']['position_decision']['field'] = field
    config['signals']['position_decision']['zero'] = zero
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths('saved')
    paths['snapshot_dir'].mkdir(parents=True, exist_ok=True)
    (paths['snapshot_dir'] / 'strategy_run.json').write_text(json.dumps(config))
    external = tmp_path / 'mutable.json'
    changed = dict(config, signals={'entry': {'op': 'eq', 'left': 'WRONG', 'right': 9}})
    external.write_text(json.dumps(changed))
    (paths['snapshot_dir'] / 'run_snapshot.json').write_text(json.dumps({
        'resolved_configs': {'run_config': {'config_path': str(external)}}
    }))
    overview = MetricsContractPayloadService(registry)._strategy_summary('saved', {})
    app = AppPayloadService(tmp_path, registry)._strategy_summary('saved')
    for summary in (overview, app):
        assert f'{field} > 0: long' in summary['entry_rule']
        assert f'{field} < 0: short' in summary['entry_rule']
        assert ('keep current position' if zero == 'no_action' else 'flat') in summary['exit_rule']
        assert 'hold current filled position until target changes' in summary['exit_rule']
        assert 'first open strictly after decision availability' in summary['execution_label']
        assert 'fee 10 bps' in summary['cost_label']
        assert 'slippage 5 bps' in summary['cost_label']
        assert 'WRONG' not in json.dumps(summary)
    costs = [item for item in overview['logic_steps'] if item['kind'] == 'Costs']
    assert len(costs) == 1
    assert 'fee 10 bps' in costs[0]['detail']
