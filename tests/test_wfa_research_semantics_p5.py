from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import UnifiedPortfolioWFARunner, _NoSelectionOutcome
from app.api.payload_builders.wfa import _WfaPayloadMixin
import pytest


def test_saved_wfa_research_counts_never_use_winner_count_as_search_count():
    rows = [{'semantic_combo': {'p': 1}, 'candidate_count': 20}, {'semantic_combo': {'p': 2}, 'candidate_count': 20}]
    summary = _WfaPayloadMixin._saved_research_summary({'research_mode': 'is_optimization', 'candidate_count': 20}, rows, 2)
    assert summary == {'research_mode': 'is_optimization', 'search_candidate_count': 20, 'selected_parameter_set_count': 2}
    historical = _WfaPayloadMixin._saved_research_summary({}, [{'semantic_combo': {'p': 1}}], 1)
    assert historical == {'research_mode': 'unknown', 'search_candidate_count': None, 'selected_parameter_set_count': 1}
    for mode in ('fixed_parameter_validation', 'fixed_policy_validation'):
        assert _WfaPayloadMixin._saved_research_summary({'research_mode': mode, 'candidate_count': 1}, [{'candidate_count': 1}], 1)['research_mode'] == mode
    assert _WfaPayloadMixin._saved_research_summary({'research_mode': 'fixed_parameter_validation', 'candidate_count': 1}, rows, 2)['research_mode'] == 'unknown'
    assert _WfaPayloadMixin._saved_research_summary({'workflow': 'window_is_optimization', 'candidate_count': 1}, [], 1)['research_mode'] == 'fixed_parameter_validation'
    assert _WfaPayloadMixin._saved_research_summary({'workflow': 'rolling_validation', 'candidate_count': 1}, [], 1)['research_mode'] == 'fixed_policy_validation'
    assert _WfaPayloadMixin._saved_research_summary({'workflow': 'walk_forward_analysis', 'candidate_count': 20}, rows, 2)['research_mode'] == 'is_optimization'
    assert _WfaPayloadMixin._saved_research_summary({'workflow': 'rolling_validation', 'candidate_count': 1}, rows, 2)['research_mode'] == 'unknown'


def test_wfa_rankable_count_excludes_null_metrics_after_eligibility():
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.selection_constraints = {'enabled': True}
    items = [{'candidate': {'candidate_id': 'a'}, 'metrics': {'sharpe': 2}, 'viability': {'passed': True}},
             {'candidate': {'candidate_id': 'b'}, 'metrics': {'sharpe': None}, 'viability': {'passed': True}},
             {'candidate': {'candidate_id': 'c'}, 'metrics': {'sharpe': 3}, 'viability': {'passed': False}}]
    for item in items:
        item['viability'].update(reasons=[], active_rebalance_count=1, exposure_ratio=.1, nonzero_return_days=1, max_lookback=1)
    chosen = runner._select_candidate(items, 'sharpe')
    assert chosen['selection_pool_metadata']['pool_count'] == 2
    assert chosen['selection_pool_metadata']['rankable_count'] == 1
    with pytest.raises(_NoSelectionOutcome) as exc:
        runner._select_candidate(items[1:], 'sharpe')
    assert exc.value.rankable_count == 0


def test_wfa_builder_preserves_saved_search_and_primary_artifact(tmp_path, monkeypatch):
    import json
    import pandas as pd
    from app.api.service import AppAPIService
    from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL
    from tests.support.app_api_contract_fixtures import publish_test_result_package
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: {'status': 'mocked'})
    service = AppAPIService(tmp_path)
    run = 'wfa_p5_saved'
    snapshot = service.registry.build_run_paths(run)['snapshot_dir']
    out = snapshot / 'managed_artifacts' / VALIDATION_WORKFLOW_CANONICAL
    out.mkdir(parents=True)
    artifacts = []
    for objective in ('sharpe', 'calmar'):
        path = out / f'wfa_{objective}.parquet'
        pd.DataFrame([{'window_id': n, 'objective': objective, 'semantic_combo': json.dumps({'p': n}),
                       'wfa_row_type': 'selected_optimum', 'workflow': 'walk_forward_analysis',
                       'candidate_count': 20, 'rankable_count': 17, 'selection_metric': objective,
                       'train_start': '2020-01-01', 'train_end': '2020-06-01', 'test_start': '2020-06-02', 'test_end': '2020-07-01',
                       'is_sharpe': 1.0, 'oos_sharpe': -0.5, 'oos_total_return': -0.1} for n in (1, 2)]).to_parquet(path, index=False)
        artifacts.append({'artifact_type': 'wfa_parquet', 'path': str(path)})
    sidecar = out / 'wfa_metadata.json'
    sidecar.write_text(json.dumps({'workflow':'walk_forward_analysis', 'research_mode':'is_optimization', 'candidate_count':20, 'window_count':2}))
    (snapshot / 'wfa_run.json').write_text(json.dumps({'optimizer': {'primary_objective':'sharpe'}}))
    service.registry.write_registry_entry({'run_id':run, 'module':VALIDATION_WORKFLOW_CANONICAL, 'status':'completed'})
    publish_test_result_package(service.registry, run, artifacts + [{'artifact_type':'audit_sidecar','path':str(sidecar)}], workflow=VALIDATION_WORKFLOW_CANONICAL)
    payload=json.loads(service.payloads.ensure_wfa_dashboard_payload(run).read_text(encoding='utf8'))
    assert payload['projection_revision'] == 'saved_window_verdict.v4'
    assert payload['batch_metadata']['candidate_count'] == 2
    assert payload['batch_metadata']['search_candidate_count'] == 20
    assert payload['batch_metadata']['selected_parameter_set_count'] == 2
    assert all(row['objective'] == 'sharpe' and row['rankable_count'] == 17 and row['oos_sharpe'] == -.5 for row in payload['rows'])


@pytest.mark.parametrize('score,passing,reason', [(1.0, False, 'no_eligible_candidates'), (None, True, 'no_rankable_candidates')])
def test_unselected_window_retains_dates_and_rankable_count(monkeypatch, score, passing, reason):
    import pandas as pd
    from types import SimpleNamespace
    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.workflow_id='walk_forward_analysis'
    runner.objectives=['sharpe']
    runner.selection_constraints={'enabled':True}
    runner.wfa_config={}
    for key,value in {'_warmup_projection_evidence':[],'_derived_bar_cache_evidence':[],'_last_windowing_metadata':{},'_evaluation_interval_metadata':{},'_metrics_annualization':{},'_candidate_artifact_indexes':[],'_native_train_batches':[],'_cash_train_batches':[],'source_context':{}}.items():
        setattr(runner,key,value)
    runner.market_data_bundle=SimpleNamespace(bundle_id='b',content_hash='h',manifest_path='m')
    dates={'train_start':pd.Timestamp('2020-01-01'),'train_end':pd.Timestamp('2020-06-01'),'test_start':pd.Timestamp('2020-06-02'),'test_end':pd.Timestamp('2020-07-01')}
    candidate={'candidate_id':'test:walk_forward_analysis:fixed','params':{},'config':{}}
    viability={'passed':passing,'reasons':[],'active_rebalance_count':1,'exposure_ratio':.1,'nonzero_return_days':1,'max_lookback':1}
    monkeypatch.setattr(runner,'_windows',lambda:[dates])
    monkeypatch.setattr(runner,'_candidate_configs',lambda:[candidate])
    monkeypatch.setattr(runner,'_candidate_budget_metadata',lambda *a:{})
    monkeypatch.setattr(runner,'_required_warmup_sessions',lambda _: {'required_execution_sessions':0})
    monkeypatch.setattr(runner,'_slice_market_data',lambda *a,**k:{'close':pd.DataFrame({'x':[1]})})
    monkeypatch.setattr(runner,'_evaluation_decision_bar_count',lambda *a:1)
    monkeypatch.setattr(runner,'_run_train_candidates',lambda **k: ([{'candidate':candidate,'metrics':{'sharpe':score},'viability':viability}], 'mock'))
    monkeypatch.setattr(runner,'_candidate_row',lambda **k:{'window_id':1})
    result=runner.run()
    outcome=result.metadata['selection_outcomes'][0]
    assert result.selected_optimum.empty and outcome['reason']==reason and outcome['rankable_count']==0 and outcome['candidate_count']==1
    assert outcome['train_start'].startswith('2020-01-01') and outcome['test_end'].startswith('2020-07-01')
