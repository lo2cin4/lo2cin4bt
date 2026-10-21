"""Integration acceptance for real process/thread projection contention."""
from concurrent.futures import ThreadPoolExecutor
import os
import json
from pathlib import Path
import subprocess
import sys

from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.registry import AppRegistry
from tests.test_artifact_coordination import event, close
from tests.test_shared_chart_series import _commit_shared_files
import pytest


WORKER = '''
import json,os,sys,threading; import time
print(json.dumps({'stage':'started','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from app.runtime.registry import AppRegistry
from app.api.shared_chart_series import SharedChartSeriesStore
registry=AppRegistry(Path(sys.argv[1]))
start=threading.Barrier(2)
def put(i):
    start.wait(5)
    return SharedChartSeriesStore(registry).put('run',('same' if sys.argv[2]=='same' else sys.argv[2]+str(i)),[1,2,3])
print(json.dumps({'stage':'imports_and_registry_ready','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
print(json.dumps({'ready':True,'pid':os.getpid()}),flush=True)
sys.stdin.readline()
with ThreadPoolExecutor(2) as pool:
    refs=list(pool.map(put,range(2)))
print(json.dumps({'refs':refs}),flush=True)
'''


@pytest.mark.parametrize('kinds', [('A','B'), ('same','same')])
def test_two_processes_two_threads_every_successful_ref(tmp_path, kinds):
    store = SharedChartSeriesStore(AppRegistry(tmp_path))
    workers = []
    try:
        for kind in kinds:
            workers.append(subprocess.Popen(
                [sys._base_executable, '-B', '-c', WORKER, str(tmp_path), kind],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1', PYTHONPATH=os.pathsep.join(sys.path))))
        for worker in workers:
            ready = event(worker)
            assert ready == {'ready': True, 'pid': worker.pid}
        for worker in workers:
            worker.stdin.write('\n')
            worker.stdin.flush()
        refs = []
        for worker in workers:
            refs.extend(event(worker)['refs'])
            assert worker.wait(15) == 0
        assert len(refs) == 4
        _commit_shared_files(store, 'run')
        for ref in refs:
            assert store.load('run', ref, expected_kind=ref['kind']) == [1, 2, 3]
    finally:
        for worker in workers:
            close(worker)


def test_shared_writer_obeys_common_coordinator(tmp_path):
    from app.runtime.artifact_coordination import registry_scope
    import hashlib
    import threading

    store = SharedChartSeriesStore(AppRegistry(tmp_path))
    started = threading.Event()

    def put():
        started.set()
        return store.put('run', 'A', [1])

    with ThreadPoolExecutor(1) as pool:
        with registry_scope(store.registry, 'run', 'shared', hashlib.sha256(b'[1]').hexdigest()):
            future = pool.submit(put)
            assert started.wait(3)
            import time
            time.sleep(.1)
            assert not future.done(), 'writer bypassed OS coordinator'
        ref = future.result(5)
    _commit_shared_files(store, 'run')
    assert store.load('run', ref) == [1]


METRICS_WORKER = r'''
import json,os,sys,threading; import time
print(json.dumps({'stage':'started','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from app.runtime.registry import AppRegistry
from app.api.metrics_contract_payload import MetricsContractPayloadService
registry=AppRegistry(Path(sys.argv[1]))
service=MetricsContractPayloadService(registry)
original=service.shared_series.write_json
def counted(path,payload):
    if path.name=='metrics_overview_payload.json':
        with (Path(sys.argv[1])/('published-'+str(os.getpid()))).open('a') as out:
            out.write('publish\n')
    return original(path,payload)
service.shared_series.write_json=counted
start=threading.Barrier(2)
def read(i):
    start.wait(5)
    summary=service.load('contract-run',force=(sys.argv[2]=='force' and i==0))
    series=service.load_series('contract-run',candidate_ids=['candidate_a:single_backtest:fixed'])
    assert summary['rows'][0]['sharpe']==1.2
    assert series['series'][0]['y']==[100.0,101.0]
    return {'summary':summary,'series':series}
print(json.dumps({'stage':'imports_and_registry_ready','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
print(json.dumps({'ready':True,'pid':os.getpid()}),flush=True)
sys.stdin.readline()
with ThreadPoolExecutor(2) as pool:
    responses=list(pool.map(read,range(2)))
print(json.dumps({'responses':responses}),flush=True)
'''


def _pair(script, root, modes):
    workers = []
    try:
        for mode in modes:
            workers.append(subprocess.Popen(
                [sys._base_executable, '-B', '-c', script, str(root), mode],
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                text=True, env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1', PYTHONPATH=os.pathsep.join(sys.path))))
        for worker in workers:
            ready = event(worker)
            assert ready == {'ready': True, 'pid': worker.pid}
        for worker in workers:
            worker.stdin.write('\n')
            worker.stdin.flush()
        responses = []
        for worker in workers:
            response = event(worker)
            assert worker.wait(15) == 0
            stages = worker.stderr.read()
            with (Path(root) / f'child-{worker.pid}-response.json').open('x') as out:
                json.dump({'pid':worker.pid,'stages':stages,'response':response},out)
            responses.append(response)
        return responses
    finally:
        for worker in workers:
            close(worker)


def test_metrics_cold_once_and_force_read_all_responses(tmp_path):
    from tests.test_metrics_contract_payload import _contract_run
    _contract_run(tmp_path)
    cold = _pair(METRICS_WORKER, tmp_path, ['cold', 'cold'])
    assert sum(len(item['responses']) for item in cold) == 4
    publications = sum(len(path.read_text().splitlines()) for path in tmp_path.glob('published-*'))
    assert publications == 1
    warm = _pair(METRICS_WORKER, tmp_path, ['force', 'read'])
    assert sum(len(item['responses']) for item in warm) == 4
    for batch in cold + warm:
        for response in batch['responses']:
            assert response['summary']['rows'][0]['sharpe'] == 1.2
            assert response['series']['series'][0]['y'] == [100.0, 101.0]


PACKAGE_WORKER = '''
import json,os,sys; import time
print(json.dumps({'stage':'started','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
from pathlib import Path
from app.runtime.result_package import ResultPackageStore
from tests.test_result_package_v1 import _artifact
root=Path(sys.argv[1])
store=ResultPackageStore(root)
artifact=_artifact(root,sys.argv[2]+'.json',candidate_id='c-1')
artifact['artifact_type']='extra_'+sys.argv[2]+'_json'
print(json.dumps({'stage':'imports_and_registry_ready','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
print(json.dumps({'ready':True,'pid':os.getpid()}),flush=True)
sys.stdin.readline()
manifest=store.append_artifacts(run_id='run-1',artifacts=[artifact])
print(json.dumps({'paths':[r['relative_path'] for r in manifest['artifacts']]}),flush=True)
'''


def test_package_concurrent_append_preserves_every_success(tmp_path):
    from app.runtime.result_package import ResultPackageStore
    from tests.test_result_package_v1 import _artifact
    store = ResultPackageStore(tmp_path)
    store.publish(run_id='run-1', workflow='single', candidates=[{'candidate_id': 'c-1'}],
                  artifacts=[_artifact(tmp_path, 'base.json', candidate_id='c-1')])
    results = _pair(PACKAGE_WORKER, tmp_path, ['one', 'two'])
    final = store.load_committed('run-1')
    paths = {row['relative_path'] for row in final['artifacts']}
    assert paths == {'base.json', 'one.json', 'two.json'}
    for success in results:
        assert set(success['paths']) <= paths
    for path in paths:
        store.verify_artifact_path('run-1', tmp_path / path)


DETAIL_WORKER = r'''
import json,os,sys,time,threading
print(json.dumps({'stage':'started','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from app.runtime.registry import AppRegistry
from app.runtime.detail_projection import _DetailProjectionMixin
from app.api.backtest_detail_contract import BacktestDetailContractService
from app.api.shared_chart_series import SharedChartSeriesStore
from tests.test_backtest_detail_contract import _publish_detail
root=Path(sys.argv[1])
registry=AppRegistry(root)
class FixtureProjection(_DetailProjectionMixin):
    def __init__(self): self.registry=registry
    def _materialize_backtest_detail_locked(self,run_id,backtest_id):
        paths=registry.resolve_run_paths(run_id)
        payload={'schema_version':'backtest_detail_bundle.v3',
                 'contract_id':'lo2cin4bt.backtest_detail_bundle.v3',
                 'run_id':run_id,'backtest_id':backtest_id,
                 'ohlc':[{'time':'2024-01-01','open':1,'high':1,'low':1,'close':1}],
                 'source_hashes':['a'*64],
                 'artifact_source_refs':[str(paths['snapshot_dir']/'canonical.json')]}
        path=paths['chart_payload_dir']/'backtest_detail_candidate-a.json'
        shared=SharedChartSeriesStore(registry)
        shared.write_json(path,shared.compact_backtest_detail(run_id,payload))
        _publish_detail(registry,run_id,backtest_id,path,payload['schema_version'])
        with (root/('detail-generated-'+str(os.getpid()))).open('a') as out: out.write('1\n')
        return path
runtime=FixtureProjection()
start=threading.Barrier(2)
def read(i):
    start.wait(5)
    runtime.materialize_backtest_detail('detail-run','candidate-a')
    payload=BacktestDetailContractService(registry).load_initial('detail-run','candidate-a')
    assert payload['backtest_id']=='candidate-a'
    assert payload['ohlc'][0]['close']==1
    return payload
print(json.dumps({'stage':'imports_and_registry_ready','pid':os.getpid(),'at':time.monotonic()}),file=sys.stderr,flush=True)
print(json.dumps({'ready':True,'pid':os.getpid()}),flush=True)
sys.stdin.readline()
with ThreadPoolExecutor(2) as pool: responses=list(pool.map(read,range(2)))
print(json.dumps({'responses':responses}),flush=True)
'''


def test_detail_materialization_two_processes_all_readers(tmp_path):
    registry = AppRegistry(tmp_path)
    paths = registry.build_run_paths('detail-run')
    with (paths['snapshot_dir'] / 'canonical.json').open('x') as out:
        json.dump({'schema_version':'canonical_result_bundle.v1',
                   'validation':{'status':'valid'},'result_hashes':['a'*64]},out)
    responses = _pair(DETAIL_WORKER, tmp_path, ['cold', 'cold'])
    assert sum(len(batch['responses']) for batch in responses) == 4
    assert sum(len(path.read_text().splitlines()) for path in tmp_path.glob('detail-generated-*')) == 1
    for batch in responses:
        for payload in batch['responses']:
            assert payload['backtest_id'] == 'candidate-a'
            assert payload['ohlc'][0]['close'] == 1
