from pathlib import Path

from app.api.payload_builders.parameter_matrix import _ParameterMatrixMixin


class NativeService(_ParameterMatrixMixin):
    def __init__(self, rows):
        self.rows = rows

    def _load_portfolio_matrix_summary(self, run_id):
        return Path('native-summary.json'), {'rows': self.rows, 'domain_count': 20,
            'selected_count': len(self.rows), 'executed_count': len(self.rows)}

    def _now_iso(self):
        return '2026-10-26T00:00:00Z'


def project(rows, *, projection="full"):
    return NativeService(rows)._build_portfolio_parameter_matrix_payload(
        run_id='saved', overview={'result_type': 'cash_spot'},
        overview_path=Path('overview.json'), ranking_config_override=None,
        acceptance_config_override=None, projection=projection)


def row(name, x, y, sharpe, sortino=None):
    return {'backtest_id': name, 'semantic_combo': {'x': x, 'y': y},
        'Sharpe': sharpe, 'Sortino': sortino, 'Calmar': 0.2,
        'Total_return': -0.1, 'candidate_detail_locator': {'candidate_id': name}}


def test_native_two_axis_projection_preserves_saved_metrics_null_identity_and_axes():
    rows = [row('a', 2, 10, .5, .7), row('b', 2, 20, None),
            row('c', 4, 10, 0), row('d', 4, 20, -.2)]
    payload = project(rows)
    assert payload['availability'] == 'available'
    assert payload['axis_values'] == {'x': [2, 4], 'y': [10, 20]}
    assert payload['default_x_axis'] != payload['default_y_axis']
    assert {'sortino', 'calmar'} <= set(payload['objectives'])
    indexed = {item['backtest_id']: item for item in payload['rows']}
    assert indexed['a']['sortino'] == .7 and indexed['b']['sortino'] is None
    assert indexed['c']['sharpe'] == 0 and indexed['a']['total_return'] == -.1
    assert indexed['d']['params'] == {'x': 4, 'y': 20}
    assert indexed['d']['candidate_detail_locator'] == rows[3]['candidate_detail_locator']
    assert payload['execution_counts']['executed_count'] == 4
    assert payload['study_summary']['best_robust_score'] is None


def test_basic_projection_keeps_saved_metrics_and_marks_enrichment_pending(monkeypatch):
    service = NativeService([])
    from validation_workflow.HeatmapMatrixBuilder_validation_workflow import HeatmapMatrixBuilder
    def forbidden(*args, **kwargs):
        raise AssertionError('basic projection must not run research')
    monkeypatch.setattr(HeatmapMatrixBuilder, 'build_payload', forbidden)
    rows = [dict(backtest_id='a', params={'x': 2, 'y': 10}, sharpe=.5, profit_factor=1.5, win_rate=.6, trade_count=4),
            dict(backtest_id='b', params={'x': 4, 'y': 20}, sharpe=.2)]
    payload = service._build_native_parameter_matrix_payload(run_id='saved', rows=rows, param_axes=['x', 'y'],
        overview_path=Path('overview.json'), result_type='cash_spot', artifact_type='native', basic=True)
    assert payload['projection_readiness'] == {'trade_summary': 'pending', 'research': 'pending'}
    assert payload['study_summary']['accepted_candidate_count'] is None
    assert {r['backtest_id'] for r in payload['rows']} == {'a', 'b'}
    assert payload['axis_values'] == {'x': [2, 4], 'y': [10, 20]}
    assert payload['rows'][0]['sharpe'] == .5
    assert all('profit_factor' not in r and 'win_rate' not in r and 'trade_count' not in r for r in payload['rows'])


def test_basic_projection_preserves_guards_and_rejects_tampering(tmp_path, monkeypatch):
    import hashlib
    import json
    import pytest
    from types import SimpleNamespace
    from app.runtime.result_package import ResultPackageError
    rows = [row('a', 2, 10, .5), row('b', 4, 20, .2)]
    service = NativeService(rows)
    service.repo_root = tmp_path
    summary = {'rows': rows, 'domain_count': 20, 'selected_count': 2, 'executed_count': 2}
    path = tmp_path / 'summary.json'
    path.write_text(json.dumps(summary), encoding='utf8')
    canonical = tmp_path / 'canonical_result_bundle.json'
    canonical.write_text('{}', encoding='utf8')
    hashes = {p: 'sha256:' + hashlib.sha256(p.read_bytes()).hexdigest() for p in (path, canonical)}
    class Package:
        def verify_artifact_path(self, _run, supplied):
            supplied = Path(supplied)
            digest = 'sha256:' + hashlib.sha256(supplied.read_bytes()).hexdigest()
            if digest != hashes[supplied]:
                raise ResultPackageError('artifact_hash', 'tampered')
            return {'content_hash': digest}
    service.registry = SimpleNamespace(result_packages=Package(), resolve_run_paths=lambda _: {'snapshot_dir': tmp_path})
    service.cash_trade_summary_reader = lambda *_: (_ for _ in ()).throw(AssertionError('trade join ran'))
    monkeypatch.setattr(service, '_load_portfolio_matrix_summary', lambda _: (path, summary))
    checks = []
    monkeypatch.setattr(service, '_verified_matrix_metadata', lambda *args: checks.append(1))
    kwargs = dict(run_id='saved', overview={'result_type':'cash_spot'}, overview_path=path,
                  ranking_config_override={}, acceptance_config_override={}, reuse_research=True, projection='basic')
    result = service._build_portfolio_parameter_matrix_payload(**kwargs)
    assert len(checks) == 1 and len(result['rows']) == 2
    path.write_text('{"tampered":true}', encoding='utf8')
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        service._build_portfolio_parameter_matrix_payload(**kwargs)
    path.write_text(json.dumps(summary), encoding='utf8')
    canonical.write_text('{"tampered":true}', encoding='utf8')
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        service._build_portfolio_parameter_matrix_payload(**kwargs)
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        service._build_portfolio_parameter_matrix_payload(**{**kwargs, 'projection': 'full'})
    canonical.write_text('{}', encoding='utf8')
    monkeypatch.setattr(service, '_verified_matrix_metadata', lambda *args: (_ for _ in ()).throw(ResultPackageError('artifact_identity_mismatch', 'request binding')))
    with pytest.raises(ResultPackageError, match='artifact_identity_mismatch'):
        service._build_portfolio_parameter_matrix_payload(**kwargs)


def test_observed_single_varied_axis_retains_table_and_fixed_axis_values():
    payload = project([row('a', 2, 10, .5), row('b', 4, 10, .2)])
    assert payload['availability'] == 'table_only_single_axis'
    assert payload['axis_values'] == {'x': [2, 4], 'y': [10]}
    assert payload['default_x_axis'] == 'x' and payload['default_y_axis'] == ''
    assert payload['aggregation_modes'] == ['ranked_table']


def test_native_sharpe_rank_is_positive_zero_negative_missing_with_deterministic_ties():
    rows = [row('z', 2, 10, None), row('negative', 2, 20, -.2),
            row('zero', 4, 10, 0), row('b', 4, 20, .5), row('a', 6, 20, .5)]
    basic = project(rows, projection="basic")
    full = project(rows)
    for payload in (basic, full):
        assert [item['backtest_id'] for item in payload['rows']] == ['a', 'b', 'zero', 'negative', 'z']
        assert [item['rank'] for item in payload['rows']] == [1, 2, 3, 4, 5]
        assert [item['sharpe'] for item in payload['rows']] == [.5, .5, 0, -.2, None]
    assert basic['shortlist_rows'] == []
    assert all('robust_score' not in item and 'local_plateau_score' not in item for item in basic['rows'])
    assert full['research_projection_version'] == 'saved_candidate_research.v1'
    assert all('research_rank' in item for item in full['rows'])
    assert any('robust_score' in item for item in full['rows'])
