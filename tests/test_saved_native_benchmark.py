import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

import pytest


def test_saved_benchmark_only_dispatches_once_and_rejects_wrong_binding(tmp_path, monkeypatch):
    from app.runtime.result_package import ResultPackageStore
    from backtester import SavedBenchmark_backtester as mod

    import copy
    terms_request = {'strategy': {'stream_binding': {}}, 'data_requirements': {'symbols': ['BTCUSDT']},
                     'simulation': {'perpetual_execution_spec': {'account': {'identity': {'candidate_id':'a'}}},
                         'fill_model': {}, 'account': {'leverage_limit': 1}, 'venue': {'venue_id':'SIM'},
                         'clock': {'mode':'historical'}, 'risk': {'max_positions':1,'max_gross_exposure':1,'allow_short':True}}}
    changed = copy.deepcopy(terms_request)
    changed['simulation']['account']['leverage_limit'] = 2
    assert mod.financial_terms(changed) != mod.financial_terms(terms_request)
    changed = copy.deepcopy(terms_request)
    changed['simulation']['risk']['allow_short'] = False
    assert mod.financial_terms(changed) == mod.financial_terms(terms_request)

    store = ResultPackageStore(tmp_path)
    primary = tmp_path / 'primary.json'
    primary.write_text('{"schema_version":"primary.v1","value":17}')
    store.publish(run_id='primary', workflow='single_backtest',
                  candidates=[{'candidate_id': 'primary-candidate'}], artifacts=[{
                      'path': primary, 'artifact_type': 'primary.v1', 'schema_version': 'primary.v1',
                      'candidate_id': 'primary-candidate', 'row_count': 1}])
    original = {p: p.read_bytes() for p in (primary, store.commit_path('primary'))}
    registry = SimpleNamespace(app_paths={'root': tmp_path}, result_packages=store)
    plan = {'baseline_run_id': 'benchmark-test', 'relation_run_id': 'benchmark-relation-test',
            'signature': 'a' * 64, 'primary': {'run_id': 'primary', 'candidate_id': 'primary-candidate',
                'request_hash': 'p-request', 'result_hash': 'p-result'},
            'request': {'strategy': {'strategy_id': 'benchmark-candidate'}, 'request_hash': 'b-request',
                        'simulation': {'perpetual_execution_spec': {'account': 'same-terms'}}},
            'source_bundle_id': 'source', 'source_content_hash': 'sealed', 'window': {'start': '2026-06-01', 'end': '2026-06-30'}}
    calls = []
    monkeypatch.setattr('backtester.PerpetualResult_backtester.publication_artifacts', lambda *args: None)

    def execute(registry, supplied):
        calls.append(supplied['request']['strategy']['strategy_id'])
        assert supplied['request']['strategy']['strategy_id'] != supplied['primary']['candidate_id']
        owner = tmp_path / 'run_snapshots/benchmark-test/managed_artifacts/account'
        owner.mkdir(parents=True)
        path = owner / 'perpetual_backtest_result.v1.json'
        path.write_text(json.dumps({'schema_version': 'perpetual_backtest_result.v1', 'candidate_id': 'benchmark-candidate',
            'request_hash': 'b-request', 'source_bundle_id': 'source', 'source_content_hash': 'sealed',
            'execution_spec': supplied['request']['simulation']['perpetual_execution_spec']}))
        (owner/'bound_benchmark_request.json').write_text(json.dumps(supplied['request']))
        (owner/'mandatory_validation.json').write_text(json.dumps({'result_hash': 'b-result'}))
        store.publish(run_id='benchmark-test', workflow='single_backtest',
                      candidates=[{'candidate_id': 'benchmark-candidate'}], artifacts=[{
                          'path': path, 'artifact_type': 'perpetual_backtest_result.v1', 'schema_version': 'perpetual_backtest_result.v1',
                          'candidate_id': 'benchmark-candidate', 'row_count': 1},
                          {'path': owner/'bound_benchmark_request.json', 'artifact_type': 'engine_request.v2', 'schema_version': 'engine_request.v2','row_count':1},
                          {'path': owner/'mandatory_validation.json', 'artifact_type': 'mandatory_validation.v1', 'schema_version': 'mandatory_validation.v1','row_count':1}])
        return {'run_id': 'benchmark-test', 'candidate_id': 'benchmark-candidate',
                'request_hash': 'b-request', 'result_hash': 'b-result', 'native_result_path': str(path)}

    monkeypatch.setattr(mod, '_execute_and_publish', execute)
    first = mod.produce_prepared(registry, plan)
    second = mod.produce_prepared(registry, plan)
    assert not first['reused'] and second['reused']
    assert calls == ['benchmark-candidate']
    assert all(p.read_bytes() == value for p, value in original.items())
    wrong = dict(plan, primary=dict(plan['primary'], result_hash='wrong-primary'))
    with pytest.raises(ValueError, match='binding'):
        mod.produce_prepared(registry, wrong)
    assert calls == ['benchmark-candidate']
