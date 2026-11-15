def test_verified_source_hit_uses_package_byte_proof_without_json_decode(tmp_path, monkeypatch):
    import json
    from app.api.matrix_projection import verify_dependencies
    from app.runtime.result_package import ResultPackageError
    import pytest

    source = tmp_path / 'ledger.json'
    source.write_bytes(b'{"x":1}')
    record = {'relative_path': 'ledger.json', 'artifact_type': 'cash_ledger', 'size_bytes': 7,
              'content_hash': 'sha256:5041bf1f713df204784353e82f6a4a535931cb64f1f4b4a5aeaffcb720918b22'}
    class Package:
        def load_committed(self, run):
            return {'workflow': 'matrix', 'candidates': [{'candidate_id': 'c'}], 'artifacts': [record]}
        def _resolve_record_path(self, value):
            return source
        def require_artifact_path(self, run, path):
            return record
        def _measure_file(self, path):
            import hashlib
            raw = path.read_bytes()
            return len(raw), 'sha256:' + hashlib.sha256(raw).hexdigest()
    deps = {'owners': {'r': {'types': ['cash_ledger'], 'manifest': {'workflow': 'matrix',
            'candidates': ['c'], 'artifacts': [record]}}}, 'refs': [{'run_id': 'r', 'record': record}]}
    monkeypatch.setattr(json, 'loads', lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError('ledger decoded')))
    assert verify_dependencies(Package(), deps)
    source.write_bytes(b'{"x":2}')
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        verify_dependencies(Package(), deps)


def test_projection_artifact_does_not_change_source_manifest():
    from app.api.matrix_projection import ARTIFACT_TYPE, source_manifest
    source = {'workflow': 'matrix', 'candidates': [{'candidate_id': 'c'}],
              'artifacts': [{'artifact_type': 'canonical', 'relative_path': 'a'}]}
    enriched = {**source, 'artifacts': source['artifacts'] + [{'artifact_type': ARTIFACT_TYPE, 'relative_path': 'derived'}]}
    assert source_manifest(source, ['canonical']) == source_manifest(enriched, ['canonical'])


def test_default_hit_returns_persisted_payload_without_builder(monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from app.api import matrix_projection as m
    from app.runtime import result_package as rp
    from backtester import EngineRequest_backtester as request
    from app.api import service as service_module

    class Package:
        app_root = '/unused'
        def read_scope(self): return nullcontext()
        def matrix_snapshot_scope(self): return nullcontext(({}, {}))
    class Service:
        registry = SimpleNamespace(result_packages=Package())
        def _parameter_matrix_scoped(self, *args, **kwargs):
            raise AssertionError('hit rebuilt ledger/research/benchmark')
    monkeypatch.setattr(m, 'coordinate', lambda *a, **k: nullcontext())
    monkeypatch.setattr(request, 'matrix_request_validation_scope', lambda: nullcontext())
    monkeypatch.setattr(service_module, '_matrix_executable_read_scope', lambda: nullcontext())
    monkeypatch.setattr(m, 'runtime_identity', lambda _: {'engine': 'one'})
    monkeypatch.setattr(m, '_existing', lambda *_: {'identity': {'engine': 'one'}, 'dependencies': {},
                        'direct_sources': {'sealed': {'a': 'hash'}, 'rebuildable': {}}, 'payload': {'rows': [1]}})
    monkeypatch.setattr(m, 'direct_sources', lambda *_: {'sealed': {'a': 'hash'}, 'rebuildable': {}})
    monkeypatch.setattr(m, 'verify_dependencies', lambda *_: True)
    assert m.default_projection(Service(), 'run') == {'rows': [1]}


def test_saved_projection_lifecycle_and_source_failure(tmp_path, monkeypatch):
    import json
    from contextlib import nullcontext
    from types import SimpleNamespace
    import pytest
    from app.api import matrix_projection as m
    from app.api import service as service_module
    from app.api.metrics_contract_payload import MetricsContractPayloadService
    from app.runtime.result_package import ResultPackageError, ResultPackageStore
    from backtester import EngineRequest_backtester as request

    root = tmp_path / 'app'
    root.mkdir()
    snapshot = root / 'run_snapshots' / 'run'
    snapshot.mkdir(parents=True)
    (snapshot / 'strategy_run.json').write_text('{"data": {}}', encoding='utf8')
    src = snapshot / 'source.json'
    src.write_text('{"schema_version":"source.v1"}', encoding='utf8')
    package = ResultPackageStore(root)
    def publish_source():
        return package.append_artifacts(run_id='run', artifacts=[{'path': str(src), 'artifact_type': 'canonical_result_bundle_json',
            'schema_version': 'source.v1', 'row_count': 1}], replace_artifact_types=['canonical_result_bundle_json'])
    package.publish(run_id='run', workflow='parameter_matrix', candidates=[{'candidate_id':'c'}],
        artifacts=[{'path':str(src), 'artifact_type':'canonical_result_bundle_json', 'schema_version':'source.v1', 'row_count':1}])
    class Registry:
        result_packages = package
        def resolve_run_paths(self, run): return {'snapshot_dir': snapshot}
    class Service:
        registry = Registry()
        builds = 0
        def _parameter_matrix_scoped(self, *args, **kwargs):
            self.builds += 1
            package.verify_artifact_path('run', src)
            return {'result_type':'cash_spot', 'rows':[{'backtest_id':'c', 'Benchmark_available':False}]}
    version = {'engine':'v1'}
    direct = {'sealed': {'source':'stable'}, 'rebuildable': {'direct':'stable'}}
    monkeypatch.setattr(m, 'runtime_identity', lambda _: dict(version))
    monkeypatch.setattr(m, 'direct_sources', lambda *_: {key: dict(value) for key, value in direct.items()})
    monkeypatch.setattr(request, 'matrix_request_validation_scope', lambda: nullcontext())
    monkeypatch.setattr(service_module, '_matrix_executable_read_scope', lambda: nullcontext())
    monkeypatch.setattr(MetricsContractPayloadService, 'ensure', lambda *a, **k: None)
    first = Service()
    expected = m.default_projection(first, 'run')
    assert first.builds == 1
    second = Service()
    assert m.default_projection(second, 'run') == expected
    assert second.builds == 0
    src.write_text('{"schema_version":"source.v1","changed":true}', encoding='utf8')
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        m.default_projection(second, 'run')
    publish_source()
    assert m.default_projection(second, 'run') == expected
    assert second.builds == 1
    version['engine'] = 'v2'
    assert m.default_projection(second, 'run') == expected
    assert second.builds == 2
    version['defaults'] = {'ranking': {'objective': 'calmar'}}
    assert m.default_projection(second, 'run') == expected
    assert second.builds == 3
    direct['rebuildable']['direct'] = 'legitimate-new-projection'
    assert m.default_projection(second, 'run') == expected
    assert second.builds == 4
    direct['sealed']['source'] = 'corrupt-source'
    with pytest.raises(ResultPackageError, match='sealed matrix source changed'):
        m.default_projection(second, 'run')
    direct['sealed']['source'] = 'stable'
    identities = iter([dict(version), {**version, 'engine': 'changed-during-read'}])
    monkeypatch.setattr(m, 'runtime_identity', lambda _: next(identities))
    with pytest.raises(ResultPackageError, match='runtime identity changed during read'):
        m.default_projection(second, 'run')


def test_snapshot_records_verified_candidate_reads(tmp_path):
    from app.runtime.result_package import ResultPackageStore
    root = tmp_path / 'app'
    root.mkdir()
    source = root / 'ledger.json'
    source.write_text('{"schema_version":"ledger.v1"}', encoding='utf8')
    store = ResultPackageStore(root)
    store.publish(run_id='run', workflow='parameter_matrix', candidates=[{'candidate_id':'c'}],
        artifacts=[{'path':str(source), 'artifact_type':'ledger.v1', 'schema_version':'ledger.v1',
                    'row_count':1, 'candidate_id':'c'}])
    with store.matrix_snapshot_scope() as (entries, artifacts):
        assert store.read_artifact('run', 'c', 'ledger.v1')['schema_version'] == 'ledger.v1'
        assert 'run' in entries
        assert artifacts[source.resolve()][2] == 'run'


def test_postprocessing_uses_complete_callback_once(tmp_path, monkeypatch):
    import json
    from types import SimpleNamespace
    from app.api.payloads import AppPayloadService
    from app.api.metrics_contract_payload import MetricsContractPayloadService
    snapshot = tmp_path / 'snap'
    snapshot.mkdir()
    (snapshot / 'run_config.json').write_text('{"platform":{"workflow_id":"parameter_matrix"}}', encoding='utf8')
    (snapshot / 'canonical_result_bundle.json').write_text('{"artifact_type":"cash_spot_bundle"}', encoding='utf8')
    (snapshot / 'cash_matrix_validation.json').write_text('{}', encoding='utf8')
    (snapshot / 'baseline-complete').write_text('yes', encoding='utf8')
    class Registry:
        result_packages = SimpleNamespace(verify_artifact_path=lambda *_: None)
        def load_registry_entry(self, run): return {'module':'autorunner'}
        def resolve_run_paths(self, run): return {'snapshot_dir':snapshot}
    obj = AppPayloadService(tmp_path, Registry())
    calls = []
    obj._is_committed_cash_ledger_only_run = lambda *_: False
    obj._chart_path = lambda *_: tmp_path / 'matrix.json'
    obj._write_json = lambda p, value: p.write_text(json.dumps(value), encoding='utf8')
    obj.ensure_ai_readable_output = lambda *a, **k: tmp_path / 'review.json'
    obj.ensure_parameter_matrix_payload = lambda *_: (_ for _ in ()).throw(AssertionError('duplicate builder'))
    def callback(run):
        assert (snapshot / 'baseline-complete').is_file()
        calls.append(run)
        return {'rows':[{'x':1}]}
    obj.complete_matrix_projection = callback
    monkeypatch.setattr(MetricsContractPayloadService, 'ensure', lambda *a, **k: tmp_path / 'metrics.json')
    result = obj.ensure_run_payloads('run', module='autorunner')
    assert calls == ['run']
    assert json.loads((tmp_path / 'matrix.json').read_text()) == {'rows':[{'x':1}]}
    assert result['parameter_matrix'] == str(tmp_path / 'matrix.json')


def test_perpetual_falls_back_before_projection_preparation(tmp_path, monkeypatch):
    from contextlib import nullcontext
    from types import SimpleNamespace
    from app.api import service as sm
    from backtester import EngineRequest_backtester as request
    snapshot = tmp_path / 'snap'
    snapshot.mkdir()
    class Service:
        registry = SimpleNamespace(result_packages=SimpleNamespace(read_scope=lambda: nullcontext(),
                                      matrix_snapshot_scope=lambda: nullcontext()),
                                   resolve_run_paths=lambda _: {'snapshot_dir':snapshot})
        def _complete_matrix_projection(self, _): raise AssertionError('cash projection called')
        def _parameter_matrix_scoped(self, *a, **k): return {'result_type':'usdt_perpetual'}
    monkeypatch.setattr(request, 'matrix_request_validation_scope', lambda: nullcontext())
    monkeypatch.setattr(sm, '_matrix_executable_read_scope', lambda: nullcontext())
    assert sm.AppAPIService.parameter_matrix(Service(), 'run') == {'result_type':'usdt_perpetual'}


def test_clustering_function_change_changes_loaded_fingerprint(monkeypatch):
    from app.api.matrix_projection import _module_functions
    from validation_workflow import _dense_kmeans
    before = _module_functions(_dense_kmeans)
    def replacement(*args, **kwargs): return []
    replacement.__module__ = _dense_kmeans.__name__
    monkeypatch.setattr(_dense_kmeans, 'dense_kmeans_labels', replacement)
    assert _module_functions(_dense_kmeans) != before


def test_ai_postprocessing_registry_updates_do_not_invalidate_matrix(tmp_path):
    from types import SimpleNamespace
    from app.api.matrix_projection import direct_sources
    from app.runtime.result_package import ResultPackageStore
    root = tmp_path / 'app'
    root.mkdir()
    snapshot = root / 'run_snapshots' / 'run'
    snapshot.mkdir(parents=True)
    entry = {'strategy_id':'s', 'display_label':'label', 'symbol':'QQQ', 'artifacts_total':10, 'artifacts_ready':10}
    class Registry:
        app_paths = {'root':root}
        result_packages = ResultPackageStore(root)
        def resolve_run_paths(self, run): return {'snapshot_dir':snapshot}
        def load_registry_entry(self, run): return dict(entry)
    service = SimpleNamespace(registry=Registry())
    before = direct_sources(service, 'run')
    entry['artifacts_total'] = 11
    entry['artifacts_ready'] = 11
    assert direct_sources(service, 'run') == before
    entry['display_label'] = 'new label'
    assert direct_sources(service, 'run') != before


def test_deferred_saved_view_copy_miss_and_corruption(monkeypatch):
    import copy
    import pytest
    from contextlib import nullcontext
    from types import SimpleNamespace
    from app.api import matrix_projection as m, service as sm
    from app.runtime.result_package import ResultPackageError
    from backtester import EngineRequest_backtester as request

    payload = {'result_type':'cash_spot', 'rows':[{'Benchmark_available':True, 'value':2}],
               'shortlist_rows':[{'Benchmark_available':False, 'value':3}]}
    original = copy.deepcopy(payload)
    class Package:
        def read_scope(self): return nullcontext()
        def matrix_snapshot_scope(self): return nullcontext()
    service = SimpleNamespace(registry=SimpleNamespace(result_packages=Package()))
    monkeypatch.setattr(request, 'matrix_request_validation_scope', lambda: nullcontext())
    monkeypatch.setattr(sm, '_matrix_executable_read_scope', lambda: nullcontext())
    monkeypatch.setattr(m, 'runtime_identity', lambda _: {'engine':'v1'})
    envelope = {'identity':{'engine':'v1'}, 'dependencies':{}, 'direct_sources':{'sealed':{}, 'rebuildable':{}}, 'payload':payload}
    monkeypatch.setattr(m, '_existing', lambda *_: envelope)
    monkeypatch.setattr(m, 'verify_dependencies', lambda *_: True)
    monkeypatch.setattr(m, 'direct_sources', lambda *_: {'sealed':{}, 'rebuildable':{}})
    result = m.deferred_saved_projection(service, 'run')
    assert result['rows'][0]['Benchmark_available'] is None
    assert result['shortlist_rows'][0]['Benchmark_available'] is None
    assert result['benchmark_verification'] == 'deferred'
    assert payload == original
    envelope['identity'] = {'engine':'old'}
    assert m.deferred_saved_projection(service, 'run') is None
    envelope['identity'] = {'engine':'v1'}
    monkeypatch.setattr(m, 'verify_dependencies', lambda *_: (_ for _ in ()).throw(ResultPackageError('artifact_hash','source')))
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        m.deferred_saved_projection(service, 'run')


def test_false_full_route_hit_miss_and_corruption(tmp_path, monkeypatch):
    import pytest
    from contextlib import nullcontext
    from types import SimpleNamespace
    from app.api import matrix_projection as m, service as sm
    from app.runtime.result_package import ResultPackageError
    from backtester import EngineRequest_backtester as request
    (tmp_path / 'cash_matrix_validation.json').write_text('{}', encoding='utf8')
    class Service:
        registry = SimpleNamespace(resolve_run_paths=lambda _: {'snapshot_dir':tmp_path},
            result_packages=SimpleNamespace(read_scope=lambda: nullcontext(), matrix_snapshot_scope=lambda: nullcontext()))
        def _parameter_matrix_scoped(self, *args, **kwargs):
            assert kwargs == {'include_benchmark':False, 'projection':'full'}
            return {'old':True}
    monkeypatch.setattr(request, 'matrix_request_validation_scope', lambda: nullcontext())
    monkeypatch.setattr(sm, '_matrix_executable_read_scope', lambda: nullcontext())
    monkeypatch.setattr(m, 'deferred_saved_projection', lambda *_: {'hit':True})
    assert sm.AppAPIService.parameter_matrix(Service(), 'run', include_benchmark=False) == {'hit':True}
    monkeypatch.setattr(m, 'deferred_saved_projection', lambda *_: None)
    assert sm.AppAPIService.parameter_matrix(Service(), 'run', include_benchmark=False) == {'old':True}
    monkeypatch.setattr(m, 'deferred_saved_projection', lambda *_: (_ for _ in ()).throw(ResultPackageError('artifact_hash','source')))
    with pytest.raises(ResultPackageError, match='artifact_hash'):
        sm.AppAPIService.parameter_matrix(Service(), 'run', include_benchmark=False)
