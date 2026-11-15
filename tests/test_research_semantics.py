import json
import pandas as pd
import pytest
from app.api.service import AppAPIService
from app.runtime.module_identity import VALIDATION_WORKFLOW_CANONICAL
from tests.support.app_api_contract_fixtures import publish_test_result_package


@pytest.mark.parametrize('recorded', [True, False])
def test_wfa_dashboard_preserves_saved_warmup_or_unknown(tmp_path, monkeypatch, recorded):
    monkeypatch.setattr(AppAPIService, '_prewarm_rust_batch_services', lambda self: {'status':'mocked'})
    service = AppAPIService(tmp_path)
    run = 'warmup_fixture'
    snapshot = service.registry.build_run_paths(run)['snapshot_dir']
    out = snapshot / 'managed_artifacts' / VALIDATION_WORKFLOW_CANONICAL
    out.mkdir(parents=True)
    rows = [{'window_id':1, 'objective':'sharpe', 'semantic_combo':'{"fast":10}', 'wfa_row_type':'selected_optimum', 'workflow':'walk_forward_analysis', 'linked_backtest_run_id':'child1', 'linked_backtest_id':'candidate', 'accepted':True, 'review_status':'Pass', 'is_sharpe':.4, 'oos_sharpe':.1}]
    artifact = out / 'wfa_selected_optimum_sharpe.parquet'
    pd.DataFrame(rows).to_parquet(artifact, index=False)
    # Compact values from the saved QQQ first IS/OOS metadata, not runtime inputs.
    projections = [{'window_id':1, 'scope':'train', 'complete':False, 'strategy_max_lookback_bars':240,
                    'available_decision_bars_or_periods':0, 'required_execution_sessions':0},
                   {'window_id':1, 'scope':'test', 'complete':True, 'strategy_max_lookback_bars':240,
                    'available_decision_bars_or_periods':1988, 'required_execution_sessions':240}]
    metadata = {'workflow':'walk_forward_analysis', 'row_contract':'selected_optimum_per_window', 'window_count':1}
    if recorded:
        metadata['warmup_projection'] = projections
    sidecar = out / 'wfa_metadata.json'
    sidecar.write_text(json.dumps(metadata), encoding='utf8')
    (snapshot / 'wfa_run.json').write_text(json.dumps({'optimizer':{'primary_objective':'sharpe'}}), encoding='utf8')
    service.registry.write_registry_entry({'run_id':run,'module':VALIDATION_WORKFLOW_CANONICAL,'status':'completed'})
    publish_test_result_package(service.registry,run,[{'artifact_type':'wfa_parquet','path':str(artifact)},{'artifact_type':'audit_sidecar','path':str(sidecar)}],workflow=VALIDATION_WORKFLOW_CANONICAL)
    payload = service.wfa_dashboard(run)
    assert payload['projection_revision'] == 'saved_window_verdict.v4'
    assert payload['batch_metadata']['warmup_projection'] == (projections if recorded else None)
    if recorded:
        assert projections[0]['complete'] is False and projections[0]['strategy_max_lookback_bars'] == 240
        assert projections[0]['required_execution_sessions'] == 0 and projections[1]['complete'] is True