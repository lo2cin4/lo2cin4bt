"""Registration tests; no synthetic price or financial calculations."""
import json
import os
import hashlib
from pathlib import Path

import pytest

from app.runtime.artifact_store import _ArtifactStoreMixin
from app.runtime.runtime import AppRuntimeService


@pytest.mark.skipif(os.name != 'nt', reason='Windows I/O namespace regression')
def test_native_file_verification_accepts_windows_long_paths(tmp_path):
    from backtester.PerpetualResult_backtester import _verify_artifact_files
    from runtime_contracts.windows_path_io import io_path
    root = tmp_path
    while len(str(root)) < 290:
        root /= 'managed_snapshot_component'
    Path(io_path(root)).mkdir(parents=True)
    data = b'file identity fixture, no financial values'
    digest = 'sha256:' + hashlib.sha256(data).hexdigest()
    journal = root / 'period.sqlite'
    Path(io_path(journal)).write_bytes(data)
    refs = {}
    for role in ('execution_equity_curve', 'perpetual_account_history',
                 'perpetual_fills', 'perpetual_valuation_series'):
        path = root / (role + '.parquet')
        Path(io_path(path)).write_bytes(data)
        refs[role] = dict(path=str(path), row_count=1, sha256=digest)
    result = dict(journal_path=str(journal), journal_sha256=digest,
                  locator_path=str(root / 'candidate_detail_locator.json'), artifacts=refs)
    Path(io_path(root / 'perpetual_backtest_result.v1.json')).write_text(json.dumps(result))
    _verify_artifact_files(result, {'table_row_counts': {role: 1 for role in refs}}, root)


@pytest.mark.parametrize('name,kind', [
    ('perpetual_account_history.parquet', 'perpetual_account_history.v1'),
    ('perpetual_fills.parquet', 'perpetual_fills.v1'),
    ('perpetual_valuation_series.parquet', 'perpetual_valuation_series.v1'),
    ('perpetual_backtest_result.v1.json', 'perpetual_backtest_result.v1'),
])
def test_perpetual_native_artifacts_have_explicit_types(name, kind):
    assert _ArtifactStoreMixin()._classify_artifact(Path(name)) == (
        kind, ['backtest_explorer'], False)


def test_backtest_index_keeps_perpetual_result_type(tmp_path):
    runtime = AppRuntimeService(tmp_path)
    run_id = 'perpetual-registration'
    candidate = 'generic_config:single_backtest:fixed'
    runtime.registry.build_run_paths(run_id)
    runtime._write_backtest_result_index(run_id, {'results': [{
        'Backtest_id': candidate, 'strategy_id': candidate,
        'result_type': 'usdt_perpetual',
        'params': {'execution_backend': 'rust_perpetual_account'},
    }]})
    snapshot = runtime.registry.resolve_run_paths(run_id)['snapshot_dir']
    rows = json.loads((snapshot / 'backtest_result_index.json').read_text())['backtests']
    assert rows[0]['result_type'] == 'usdt_perpetual'


def test_publication_rejects_unvalidated_perpetual_result(tmp_path):
    runtime = AppRuntimeService(tmp_path)
    run_id = 'perpetual-unproven'
    runtime.registry.build_run_paths(run_id)
    with pytest.raises(ValueError, match='perpetual_result'):
        runtime._publish_result_package(run_id=run_id, workflow='backtest',
            artifacts=[], artifact_manifest={'artifacts': []}, backtest_results={
                'perpetual_backtest_result': {'candidate_id': 'candidate-unproven'},
                'results': [{'Backtest_id': 'candidate-unproven'}],
            })
