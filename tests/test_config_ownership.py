import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from app.api.scheduler import AppBatchScheduler
from app.runtime.registry_state import _RegistryStateMixin


def test_nested_execution_inputs_leave_authored_catalog_unchanged(tmp_path):
    runs = tmp_path / 'workspace' / 'runs'
    wfa = tmp_path / 'workspace' / 'wfa'
    runs.mkdir(parents=True)
    wfa.mkdir()
    class Registry(_RegistryStateMixin):
        repo_root = tmp_path
        product_root = tmp_path
        workspace = {'runs': runs, 'wfa': wfa}
    registry = Registry()
    for name, period in [('custom-a.json', 10), ('custom-b.json', 20)]:
        (runs / name).write_text(json.dumps({'platform': {'display_label':'Same strategy'}, 'period':period}), encoding='utf8')
    before = {Path(x['value']).name for x in registry.list_run_configs()}
    assert before == {'custom-a.json', 'custom-b.json'}
    assert len(registry.list_wfa_configs()) == 0
    scheduler = AppBatchScheduler.__new__(AppBatchScheduler)
    scheduler.runtime = SimpleNamespace(repo_root=tmp_path, product_root=tmp_path)
    for task in ('first', 'second'):
        strategy = runs / '_execution' / task / 'strategy.json'
        wrapper = wfa / '_execution' / task / 'wrapper.json'
        strategy.parent.mkdir(parents=True)
        wrapper.parent.mkdir(parents=True)
        strategy.write_text(json.dumps({'period':10}), encoding='utf8')
        wrapper.write_text(json.dumps({'strategy_run_path':strategy.relative_to(tmp_path).as_posix()}), encoding='utf8')
        assert scheduler._resolve_job_config('autorunner', str(strategy)) == ('autorunner', strategy.resolve())
        assert scheduler._resolve_job_config('wfa', str(wrapper)) == ('wfa', wrapper.resolve())
        reference = json.loads(wrapper.read_text(encoding='utf8'))['strategy_run_path']
        assert json.loads((tmp_path / reference).read_text(encoding='utf8'))['period'] == 10
        with pytest.raises(ValueError, match='batch config must be under'):
            scheduler._resolve_job_config('wfa', str(strategy))
    assert {Path(x['value']).name for x in registry.list_run_configs()} == before
    assert len(registry.list_wfa_configs()) == 0
    legacy = wfa / 'legacy.json'
    legacy.write_text(json.dumps({'strategy_run_path':'workspace/runs/custom-a.json'}), encoding='utf8')
    assert (tmp_path / json.loads(legacy.read_text(encoding='utf8'))['strategy_run_path']).is_file()
    outside = tmp_path.parent / (tmp_path.name + '-outside.json')
    outside.write_text('{}', encoding='utf8')
    with pytest.raises(ValueError, match='escaped repo workspace'):
        scheduler._resolve_job_config('autorunner', str(outside))