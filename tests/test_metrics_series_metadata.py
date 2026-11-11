from contextlib import nullcontext
import copy
from types import SimpleNamespace
from app.api.service import AppAPIService, AppPayloadService


def test_cash_series_excludes_only_audit_without_mutating_overview(monkeypatch,tmp_path):
    audit={'rows':[{'order_id':'preserved','target':'9007199254740993'}]}
    metadata={'candidate_id':'selected','native_result_hash':'a'*64,'request_hash':'b'*64,
              'source_content_hash':'c'*64,'currency':'USD','money_scale':9,'rebalance_audit':audit,'holdings':['VOO']}
    overview={'candidate_metadata':{'selected':metadata}}
    payload={'series':[{'backtest_id':'selected','x':['t'],'y':[0]}],'benchmark_series':{'x':['t'],'y':[1]}}
    original=copy.deepcopy((overview,payload))
    service=AppAPIService.__new__(AppAPIService)
    service.registry=SimpleNamespace(resolve_run_paths=lambda run:{'snapshot_dir':tmp_path}, result_packages=SimpleNamespace(read_scope=nullcontext))
    service.metrics_contract_payload=SimpleNamespace(load_series=lambda *a,**k:copy.deepcopy(payload))
    scoped_calls=[]
    service._cash_scoped_metrics_overview=lambda run, candidate_ids: (scoped_calls.append(candidate_ids) or overview)
    monkeypatch.setattr(AppPayloadService,'_load_json',lambda *a:{'artifact_type':'cash_spot_bundle'})
    result=service.metrics_series('run',candidate_ids=['selected'])
    assert scoped_calls == [['selected']]
    assert result['candidate_metadata']['selected']=={k:v for k,v in metadata.items() if k!='rebalance_audit'}
    assert result['series']==payload['series'] and result['benchmark_series']==payload['benchmark_series']
    assert (overview,payload)==original
    assert metadata['rebalance_audit'] is audit
