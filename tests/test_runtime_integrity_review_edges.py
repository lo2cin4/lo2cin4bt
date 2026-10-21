"""Behavior regressions for committed downloads and projection publication edges."""
from concurrent.futures import ThreadPoolExecutor
import io
import threading
import zipfile

import pytest
from fastapi.testclient import TestClient

from app.api import create_app
from app.api.service import AppAPIService
from app.api.shared_chart_series import SharedChartSeriesStore
from app.runtime.artifact_coordination import registry_scope
from app.runtime.result_package import ResultPackageError


RUN = 'review-run'
CID = 'strategy:single_backtest:fixed'


@pytest.fixture
def application(tmp_path, monkeypatch):
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: None)
    return create_app(tmp_path)


def prepared(app, *, legacy=False):
    service = app.state.app_service
    registry = service.registry
    paths = registry.build_run_paths(RUN)
    store = SharedChartSeriesStore(registry)
    payload = {'schema_version':'backtest_detail_bundle.v3',
               'contract_id':'lo2cin4bt.backtest_detail_bundle.v3',
               'run_id':RUN,'backtest_id':CID,'source_hashes':['a'*64],
               'ohlc':[{'time':'2026-01-01','close':1}],
               'trade_rows':[{'index':i} for i in range(12)]}
    index = payload if legacy else store.compact_backtest_detail(RUN,payload)
    # Deliberately differs from the conventional unversioned artifact_path.
    path = paths['chart_payload_dir']/'backtest_detail_verified.revision-a.json'
    store.write_json(path,index)
    specs = [{'path':path,'artifact_type':'backtest_detail_bundle_json',
              'schema_version':index['schema_version'],'row_count':1,'candidate_id':CID}]
    for shared in paths['shared_series_dir'].glob('*.json'):
        specs.append({'path':shared,'artifact_type':'chart_shared_series_json',
                      'schema_version':'chart_shared_series.v1','row_count':1})
    registry.result_packages.publish(run_id=RUN,workflow='single',
                                    candidates=[{'candidate_id':CID}],artifacts=specs)
    return service,path,index


def members(service,path,index):
    result={'backtest_detail.index.json':path.read_bytes()}
    def collect(value,label):
        if isinstance(value,dict) and value.get('series_id'):
            sid=value['series_id']
            source=service.registry.resolve_run_paths(RUN)['shared_series_dir']/f'{sid}.json'
            result[f'sections/{label}-{sid}.json']=source.read_bytes()
        elif isinstance(value,dict):
            for key,child in value.items():
                collect(child,f'{label}-{key}')
    collect(index.get('shared_series_refs',{}),'shared')
    collect(index.get('section_refs',{}),'sections')
    return result


def test_uncommitted_raw_file_never_downloaded(application):
    service=application.state.app_service
    path=service.backtest_detail_contract.artifact_path(RUN,CID)
    SharedChartSeriesStore.write_json(path,{'uncommitted':'secret'})
    with pytest.raises((ResultPackageError,FileNotFoundError,ValueError)):
        service.backtest_detail_raw_download(RUN,CID)


def test_two_concurrent_response_streams_match_committed_snapshot(application,monkeypatch):
    service,path,index=prepared(application)
    expected=members(service,path,index)
    downloads=[]
    ready=threading.Barrier(2)
    original=service.backtest_detail_raw_download
    def synchronize(*args):
        result=original(*args)
        downloads.append(result[0])
        ready.wait(10)  # after snapshot lock is released, before FileResponse reads
        return result
    monkeypatch.setattr(service,'backtest_detail_raw_download',synchronize)
    with TestClient(application) as client:
        with ThreadPoolExecutor(2) as pool:
            futures=[pool.submit(client.get,f'/api/app/backtests/{RUN}/{CID}/export.raw') for _ in range(2)]
            responses=[future.result(20) for future in futures]
    assert len(downloads)==2 and len(set(downloads))==2
    for response in responses:
        assert response.status_code==200,response.text
        with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
            assert set(archive.namelist())==set(expected)
            assert {name:archive.read(name) for name in archive.namelist()}==expected
    assert all(not target.exists() for target in downloads)
    assert path.read_bytes()==expected['backtest_detail.index.json']


@pytest.mark.parametrize('corrupt',['index','shared'])
def test_corrupt_committed_bytes_never_downloaded(application,corrupt):
    service,path,index=prepared(application)
    target=path if corrupt=='index' else next(service.registry.resolve_run_paths(RUN)['shared_series_dir'].glob('*.json'))
    target.write_bytes(target.read_bytes()+b' ')
    with pytest.raises((ResultPackageError,ValueError)):
        service.backtest_detail_raw_download(RUN,CID)


def test_legacy_committed_json_remains_json_response(application):
    service,path,_=prepared(application,legacy=True)
    expected=path.read_bytes()
    with TestClient(application) as client:
        response=client.get(f'/api/app/backtests/{RUN}/{CID}/export.raw')
    assert response.status_code==200,response.text
    assert response.headers['content-type'].startswith('application/json')
    assert response.content==expected
    assert path.read_bytes()==expected


def test_wfa_projection_publish_waits_for_projection_scope(application):
    registry=application.state.app_service.registry
    path=registry.build_run_paths(RUN)['chart_payload_dir']/'wfa_window_metric.json'
    SharedChartSeriesStore.write_json(path,{'schema_version':'plot_bundle_index.v1'})
    started=threading.Event()
    def publish():
        started.set()
        return registry.result_packages.publish(run_id=RUN,workflow='wfa',
            candidates=[{'candidate_id':CID}],artifacts=[{'path':path,'artifact_type':'managed_artifact',
                'schema_version':'plot_bundle_index.v1','row_count':1}])
    with ThreadPoolExecutor(1) as pool:
        with registry_scope(registry,RUN,'projection'):
            future=pool.submit(publish)
            assert started.wait(3)
            import time
            time.sleep(.15)
            assert not future.done(),'mutable WFA publication bypassed projection rank'
        manifest=future.result(5)
    assert len(manifest['artifacts'])==1


def test_response_send_failure_cleans_only_owned_snapshot(application):
    import asyncio
    from app.api.app import _OwnedDownloadResponse
    from starlette.background import BackgroundTask
    service,source,_=prepared(application)
    path,filename,cleanup=service.backtest_detail_raw_download(RUN,CID)
    assert cleanup
    sentinel=path.parent/'foreign-owned.zip'
    with sentinel.open('xb') as out:
        out.write(b'keep')
    response=_OwnedDownloadResponse(path,filename=filename,
                                   background=BackgroundTask(path.unlink,missing_ok=True))
    async def receive():
        return {'type':'http.request','body':b'','more_body':False}
    async def send(message):
        raise RuntimeError('injected disconnected transport')
    with pytest.raises(RuntimeError,match='disconnected transport'):
        asyncio.run(response({'type':'http','method':'GET','headers':[],
                              'extensions':{},'asgi':{'spec_version':'2.4'}},receive,send))
    assert not path.exists()
    assert sentinel.read_bytes()==b'keep'
    assert source.is_file()


def test_snapshot_rechecks_bytes_after_artifact_verification(application,monkeypatch):
    service,path,_=prepared(application)
    package=service.registry.result_packages
    verify=package.verify_artifact_path
    def change_after_verification(run,source):
        record=verify(run,source)
        if source==path:
            path.write_bytes(path.read_bytes()+b' ')
        return record
    monkeypatch.setattr(package,'verify_artifact_path',change_after_verification)
    with pytest.raises(ResultPackageError,match='artifact_size'):
        service.backtest_detail_raw_download(RUN,CID)


def test_uncommitted_section_ref_never_included(application):
    service,path,index=prepared(application)
    package=service.registry.result_packages
    manifest=package.load_committed(RUN)
    missing=next(row['relative_path'] for row in manifest['artifacts']
                 if row['artifact_type']=='chart_shared_series_json')
    specs=[{**row,'path':package.app_root/row['relative_path']} for row in manifest['artifacts']
           if row['relative_path']!=missing]
    package.publish(run_id=RUN,workflow='single',candidates=[{'candidate_id':CID}],artifacts=specs)
    assert (package.app_root/missing).exists()
    with pytest.raises(ResultPackageError,match='artifact_locator'):
        service.backtest_detail_raw_download(RUN,CID)


@pytest.mark.parametrize('filename',[
    'wfa_window_metric.json','wfa_dashboard_payload.json','parameter_heatmap_payload.json',
    'statanalyser_summary_payload.json','new_projection_not_previously_known.json'])
def test_managed_chart_namespace_classifies_generic_metadata(application,filename):
    from app.runtime.artifact_coordination import projection_families
    registry=application.state.app_service.registry
    path=registry.resolve_run_paths(RUN)['chart_payload_dir']/filename
    assert projection_families(registry.app_paths['root'],RUN,{
        'path':path,'schema_version':'3.8','artifact_type':'managed_artifact'})=={'projection'}


def test_projection_schema_classifies_relocated_wfa_artifact(application):
    from app.runtime.artifact_coordination import projection_families
    registry=application.state.app_service.registry
    assert projection_families(registry.app_paths['root'],RUN,{
        'path':registry.resolve_run_paths(RUN)['snapshot_dir']/'renamed.json',
        'schema_version':'plot_bundle_index.v1','artifact_type':'managed_artifact'})=={'projection'}


def test_immutable_shared_exception_requires_full_contract(application):
    from app.runtime.artifact_coordination import projection_families
    registry=application.state.app_service.registry
    artifact={'path':registry.resolve_run_paths(RUN)['shared_series_dir']/('a'*64+'.json'),
              'schema_version':'chart_shared_series.v1','artifact_type':'chart_shared_series_json'}
    assert projection_families(registry.app_paths['root'],RUN,artifact)==set()
    assert projection_families(registry.app_paths['root'],RUN,{**artifact,'schema_version':'unknown'})=={'projection'}


def test_download_waits_for_projection_before_snapshot(application):
    service,path,index=prepared(application)
    with TestClient(application) as client:
        with ThreadPoolExecutor(1) as pool:
            with registry_scope(service.registry,RUN,'projection'):
                future=pool.submit(client.get,f'/api/app/backtests/{RUN}/{CID}/export.raw')
                import time
                time.sleep(.15)
                assert not future.done(),'download bypassed projection ownership'
            response=future.result(10)
    assert response.status_code==200,response.text
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        assert archive.read('backtest_detail.index.json')==path.read_bytes()


def test_response_uses_snapshot_after_source_changes(application,monkeypatch):
    service,path,index=prepared(application)
    expected=members(service,path,index)
    original=service.backtest_detail_raw_download
    def change_after_snapshot(*args):
        result=original(*args)
        path.write_bytes(b'changed after committed snapshot')
        return result
    monkeypatch.setattr(service,'backtest_detail_raw_download',change_after_snapshot)
    with TestClient(application) as client:
        response=client.get(f'/api/app/backtests/{RUN}/{CID}/export.raw')
    assert response.status_code==200,response.text
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        assert {name:archive.read(name) for name in archive.namelist()}==expected
