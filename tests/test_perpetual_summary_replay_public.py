"""Real sealed-input production publisher and selected replay round trip."""
import json
import os
from pathlib import Path
import shutil
import time
import pytest


@pytest.mark.skipif(os.getenv('LO2CIN4BT_ACTUAL_SUMMARY_REPLAY') != '1', reason='requires original sealed actual input')
def test_actual_native_retention_and_public_replay(tmp_path):
    from app.runtime.runtime import AppRuntimeService
    from app.runtime.selected_replay import SelectedReplayService
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_contracts.windows_path_io import read_text, read_bytes, io_path
    from runtime_contracts.candidate_detail_locator import load_candidate_detail_index
    fixture_env = os.getenv('LO2CIN4BT_ACTUAL_SUMMARY_FIXTURE')
    if not fixture_env:
        pytest.skip('requires LO2CIN4BT_ACTUAL_SUMMARY_FIXTURE pointing to local sealed input')
    fixture = Path(fixture_env)
    source = Path(json.loads(read_text(fixture / 'identity.json', encoding='utf-8'))['manifest'])
    owned_root = tmp_path / ('sr-' + str(time.time_ns()))
    owned_root.mkdir()
    runtime = AppRuntimeService(owned_root)
    run_id = 'actual_summary_replay'
    snapshot = runtime.registry.build_run_paths(run_id)['snapshot_dir']
    sealed = snapshot / 'market_data_bundle' / source.parent.name
    shutil.copytree(io_path(source.parent), io_path(sealed))
    bundle = MarketDataBundleV3.open(sealed / 'manifest.json')
    config = json.loads((Path(__file__).parent / 'fixtures/perpetual/strategy-run-config-binding.json').read_text())
    config['platform']['workflow_id'] = 'parameter_matrix'
    config['parameter_domains'] = {'period':{'type':'range','start':20,'end':50,'step':30}}
    next(field for field in config['computed_fields'] if field['op']=='indicator.sma')['period']={'param_ref':'period'}
    request = build_engine_request(config)
    managed = snapshot / 'managed_artifacts'
    payload = UnifiedBacktestRunnerBacktester()._run_perpetual_v3(market_data_bundle=bundle,
        engine_request=request, strategy_config=config,
        export_config={'output_dir':str(managed), 'rust_direct_artifacts':True})
    assert all(result['result_materialization']=='summary_only' for result in payload['perpetual_backtest_results'])
    summary = runtime._write_portfolio_matrix_summary(run_id, payload)
    runtime._publish_result_package(run_id=run_id, workflow='backtest', artifacts=[summary],
        backtest_results=payload, artifact_manifest={'artifacts':[]})
    replay = runtime._replay_registry_metadata(payload['replay_inputs'])
    runtime.registry.write_registry_entry({'run_id':run_id,'status':'completed',**replay})
    service = SelectedReplayService(runtime.registry)
    candidate = payload['perpetual_backtest_results'][0]['candidate_id']
    plan = service.prepare_candidate(run_id, candidate)
    assert service.prepare_candidate(run_id, candidate) == plan
    before = read_bytes(plan.source_artifact)
    from app.api.app import create_app
    from fastapi.testclient import TestClient
    from urllib.parse import quote
    app = create_app(owned_root)
    with TestClient(app, base_url='http://127.0.0.1') as client:
        endpoint = '/api/app/runs/' + run_id + '/candidates/' + quote(candidate, safe='') + '/selected-replay'
        submitted = client.post(endpoint)
        assert submitted.status_code == 200, submitted.text
        batch = submitted.json()
        duplicate = client.post(endpoint)
        assert duplicate.status_code == 200, duplicate.text
        assert duplicate.json()['batch_id'] == batch['batch_id']
        deadline = time.monotonic() + 90
        while batch['status'] in {'queued','running'} and time.monotonic() < deadline:
            time.sleep(.1)
            batch = client.get('/api/app/batches/' + batch['batch_id']).json()
        assert batch['status']=='completed', batch
    print('ACTUAL_PUBLIC_REPLAY_ROOT=' + str(owned_root), flush=True)
    assert read_bytes(plan.source_artifact) == before
    package = runtime.registry.result_packages.load_committed(run_id)
    current = next(row for row in package['artifacts'] if row['artifact_type']=='portfolio_matrix_summary_json')
    metadata = json.loads(runtime.registry.result_packages._resolve_record_path(current).read_text())['shared_artifact_metadata']
    indexed = load_candidate_detail_index(metadata, managed_root=managed, candidate_id=candidate)
    assert {'perpetual_orders','perpetual_trade_cycles'} <= set(indexed['tables'])
    from app.api.perpetual_detail_contract import PerpetualDetailContractService
    # Strict public reader binds Full native bytes, canonical index and package refs.
    detail = PerpetualDetailContractService(runtime.registry).load_summary(run_id,candidate,metadata=metadata)
    assert detail['summary'] == payload['perpetual_backtest_results'][0]['summary']
