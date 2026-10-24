"""Verified saved-account inputs and Rust report forwarding. No financial math."""
import copy
import json
from pathlib import Path
import pyarrow.parquet as pq
from backtester.PerpetualBenchmark_backtester import read_relation, _plain, _digest
from backtester.PerpetualResult_backtester import publication_artifacts
from runtime_contracts.windows_path_io import io_path

def load_report(registry, run_id, candidate_id):
    from runtime_transport.rust_core_bridge import run_perpetual_benchmark_report_via_cli
    store=registry.result_packages
    committed=store.load_committed(run_id)
    app_root=Path(registry.app_paths['root'])
    root=registry.resolve_run_paths(run_id)['snapshot_dir']/'managed_artifacts'
    matches=[r for r in committed['artifacts'] if r['artifact_type']=='tradable_benchmark_account_file.v1'
             and Path(r['relative_path']).name=='parent_relation.json']
    saved_relation = None
    if not matches:
        from backtester.SavedBenchmark_backtester import relation_run_id
        _, primary_path = store.require_candidate_artifact(run_id,candidate_id,('perpetual_backtest_result.v1',))
        primary_owner = Path(primary_path).parent
        canonical_path = primary_owner/'canonical_result_bundle.json'
        if not canonical_path.is_file():
            canonical_path = primary_owner.parent/'canonical_result_bundle.json'
        store.verify_artifact_path(run_id,canonical_path)
        candidates = json.loads(Path(io_path(canonical_path)).read_text(encoding='utf-8'))['candidates']
        selected = [c for c in candidates if c['strategy_id']==candidate_id]
        if len(selected)!=1:raise ValueError('primary canonical candidate must be unique')
        link = relation_run_id(run_id,candidate_id,selected[0]['run_validation']['result_validation']['result_hash'])
        if not store.commit_path(link).exists():
            return dict(schema_version='perpetual_benchmark_report.v1',run_id=run_id,candidate_id=candidate_id,
                        available=False,reason='tradable_benchmark_not_requested',display_points=[],market_price_reference_is_tradable=False)
        record,path = store.require_candidate_artifact(link,candidate_id,('tradable_benchmark_relation.v1',))
        store.verify_artifact_path(link,path)
        reference=dict(path=str(path),sha256=record['content_hash'])
        relation=json.loads(Path(io_path(path)).read_text(encoding='utf-8'))
        if relation['primary']['run_id']!=run_id:raise ValueError('benchmark primary run differs')
        saved_relation=relation
    else:
        if len(matches)!=1:raise ValueError('benchmark relation must be unique')
        record=matches[0];path=app_root/record['relative_path'];store.verify_artifact_path(run_id,path)
        reference=dict(path=str(path),sha256=record['content_hash'])
        relation=read_relation(reference,root)
    if relation['primary']['candidate_id']!=candidate_id:raise ValueError('benchmark parent candidate differs')
    def read(path):return json.loads(Path(io_path(path)).read_text(encoding='utf-8'))
    accounts=[]
    for side in ('primary','benchmark'):
        binding=relation[side];account_run=binding.get('run_id',run_id)
        account_root=registry.resolve_run_paths(account_run)['snapshot_dir']/'managed_artifacts'
        native_path=_plain(binding['native_result_path']);native_path.relative_to(_plain(account_root))
        store.verify_artifact_path(account_run,native_path)
        native=read(native_path);owner=native_path.parent
        if side=='benchmark':
            store.verify_artifact_path(account_run,owner/'mandatory_validation.json')
            store.verify_artifact_path(account_run,owner/'bound_benchmark_request.json')
            report=read(owner/'mandatory_validation.json');request=read(owner/'bound_benchmark_request.json')
        else:
            canonical_path=owner/'canonical_result_bundle.json';store.verify_artifact_path(run_id,canonical_path)
            candidates=read(canonical_path)['candidates']
            selected=[c for c in candidates if c['strategy_id']==candidate_id]
            if len(selected)!=1:raise ValueError('canonical primary owner differs')
            report=selected[0]['run_validation']['result_validation']
            request_path=owner/'resolved_engine_requests.json';store.verify_artifact_path(run_id,request_path)
            requests=read(request_path)
            selected=[r for r in requests if r['strategy']['strategy_id']==candidate_id and r['request_hash']==binding['request_hash']]
            if len(selected)!=1:raise ValueError('one primary request required')
            request=selected[0]
        publication_artifacts(native,report,owner.parent)
        if (native['candidate_id']!=binding['candidate_id'] or native['request_hash']!=binding['request_hash']
            or request['request_hash']!=binding['request_hash'] or report['result_hash']!=binding['result_hash']
            or native['source_bundle_id']!=relation['source_bundle_id'] or native['source_content_hash']!=relation['source_content_hash']
            or request['workflow']['window']!=relation['window']):raise ValueError('benchmark native/request/validation/source/window binding differs')
        if native['execution_spec']!=request['simulation']['perpetual_execution_spec']:
            raise ValueError('native financial terms differ from validated request')
        terms=copy.deepcopy(native['execution_spec']);identity=terms['account']['identity']
        for key in ('candidate_id','execution_id','strategy_id'):identity.pop(key)
        terms['fill_model']=request['simulation']['fill_model']
        if saved_relation:
            from backtester.SavedBenchmark_backtester import financial_terms
            terms=financial_terms(request)
        else:
            terms['data_requirements']=request['data_requirements']
        # Native score timing must exist and agree, not inferred from fills.
        timing=native['summary'].get('display_timing') or {}
        keys=('effective_score_start','effective_score_end','history_start','mode','timing_source','timing_scope')
        if any(timing.get(k) is None for k in keys):raise ValueError('formal account timing unavailable')
        ref=native['artifacts']['perpetual_valuation_series'];valuation=_plain(ref['path'])
        if _digest(valuation)!=ref['sha256']:raise ValueError('valuation hash differs')
        parquet=pq.ParquetFile(io_path(valuation))
        if parquet.metadata.num_rows!=ref['row_count'] or ref['row_count']>200_000:raise ValueError('valuation count/budget differs')
        rows=[]
        for batch in parquet.iter_batches(batch_size=4096,columns=['Backtest_id','observation_time_ns','session_label','opening_equity_anchor','equity_atoms']):
            for row in batch.to_pylist():
                if row.pop('Backtest_id')!=binding['candidate_id']:raise ValueError('valuation candidate differs')
                rows.append(row)
        if len(rows)!=ref['row_count']:raise ValueError('full valuation count differs')
        accounts.append(dict(candidate_id=native['candidate_id'],request_hash=native['request_hash'],result_hash=report['result_hash'],
            source_bundle_id=native['source_bundle_id'],source_content_hash=native['source_content_hash'],terms=terms,
            window=(dict(requested=relation['window'],formal={k:timing[k] for k in ('effective_score_start','effective_score_end','history_start')})
                    if saved_relation else dict(requested=relation['window'],formal={k:timing[k] for k in keys})),performance=native['summary']['performance'],valuations=rows))
    payload=dict(run_id=run_id,relation_hash=reference['sha256'],primary=accounts[0],benchmark=accounts[1])
    response=run_perpetual_benchmark_report_via_cli(payload,timeout=30)
    expected=dict(schema_version='perpetual_benchmark_report.v1',run_id=run_id,candidate_id=candidate_id,
        benchmark_candidate_id=accounts[1]['candidate_id'],relation_hash=reference['sha256'],
        primary_request_hash=accounts[0]['request_hash'],benchmark_request_hash=accounts[1]['request_hash'],
        primary_result_hash=accounts[0]['result_hash'],benchmark_result_hash=accounts[1]['result_hash'],
        source_content_hash=relation['source_content_hash'],valuation_count=len(accounts[0]['valuations']))
    if (not isinstance(response,dict) or any(response.get(k)!=v for k,v in expected.items())
        or not isinstance(response.get('display_points'),list) or len(response['display_points'])>2000
        or len(json.dumps(response,allow_nan=False).encode())>512*1024):raise ValueError('Rust benchmark response identity/shape/budget differs')
    account_terms=(accounts[0]['terms']['execution_spec'] if saved_relation else accounts[0]['terms'])['account']
    response['pair_contract']=dict(currency=account_terms['identity']['base_currency'],
        money_scale=account_terms['scales']['money_scale'],window=accounts[0]['window'],
        valuation_alignment='complete_one_for_one_no_interpolation',
        validation='mandatory_native_reports_and_committed_file_sha_rechecked',
        benchmark_metrics_source='validated_native_benchmark_summary.performance',
        sample_basis='all_native_valuation_rows_including_opening_anchor')
    if len(json.dumps(response,allow_nan=False).encode())>512*1024:
        raise ValueError('benchmark report response budget exceeded')
    return response
