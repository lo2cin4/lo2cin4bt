import json

from app.runtime.registry import AppRegistry


def _entry(registry, run_id, module, created_at):
    path = registry.app_paths['run_registry'] / f'{run_id}.json'
    path.write_text(json.dumps({'run_id': run_id, 'module': module, 'status': 'completed', 'created_at': created_at}), encoding='utf-8')


def test_missing_dates_do_not_displace_dated_parent(tmp_path):
    registry = AppRegistry(tmp_path)
    _entry(registry, 'parent', 'validation_workflow', '2026-11-13T01:00:00+08:00')
    for i in range(101):
        _entry(registry, f'child-{i}', 'backtester', None)
    rows = registry.list_runs()
    assert rows[0]['run_id'] == 'parent'
    assert len(rows) == 100
    assert len(json.loads(registry.app_paths['latest_runs'].read_text(encoding='utf-8'))) == 100
    assert all(row['created_at'] is None for row in rows[1:])


def test_module_filter_precedes_latest_limit(tmp_path):
    registry = AppRegistry(tmp_path)
    _entry(registry, 'parent', 'validation_workflow', '2026-01-01T00:00:00+00:00')
    for i in range(101):
        _entry(registry, f'other-{i}', 'backtester', '2026-11-13T01:00:00+08:00')
    assert [row['run_id'] for row in registry.list_runs(module='validation_workflow')] == ['parent']
    assert len(registry.list_runs()) == 100
    assert len(json.loads(registry.app_paths['latest_runs'].read_text(encoding='utf-8'))) == 100
