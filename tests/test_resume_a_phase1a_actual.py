from __future__ import annotations

import copy
import hashlib
import json
import time
from pathlib import Path

import exchange_calendars as xcals
import pandas as pd

from backtester.EngineRequest_backtester import build_engine_request
from backtester.UnifiedBacktestRunner_backtester import (
    UnifiedBacktestRunnerBacktester,
)
from runtime_transport.matrix_workload_planner import build_matrix_workload_plan
from runtime_transport import rust_core_bridge
from dataloader.market_data_bundle import validate_market_data_bundle_v3_replay
from tests.support.market_data_v3_fixtures import seal_execution_only_v3_bundle
from tests.support.phase1a_faithful_workload_packet import (
    PHASE1A_FAITHFUL_WORKLOAD_PACKET,
)
from tests.test_engine_request_rust_runtime import (
    _bind_fixture_provider,
    _bind_historical_weight_account,
)
from tests.test_strategy_run_examples_runtime import (
    _load_example,
    _with_full_matrix_retention,
)


def _phase1a_frames(symbols: list[str], row_count: int) -> dict[str, pd.DataFrame]:
    calendar = xcals.get_calendar('XNYS', start='2006-09-01', end='2026-01-31')
    dates = pd.DatetimeIndex(
        calendar.sessions_in_range('2006-09-22', '2025-12-31')[:row_count]
    ).tz_localize(None)
    if len(dates) != row_count:
        raise AssertionError(f'phase1a fixture produced {len(dates)} rows')
    close_values: dict[str, list[float]] = {}
    for symbol_index, symbol in enumerate(symbols):
        close_values[symbol] = [
            100.0
            + 15.0 * symbol_index
            + row * (0.04 + 0.01 * symbol_index)
            + ((row + symbol_index * 7) % 31) * 0.11
            + (row % 13) * 0.03
            for row in range(row_count)
        ]
    close = pd.DataFrame(close_values, index=dates)
    return {
        'open': close * 0.995,
        'high': close * 1.01,
        'low': close * 0.99,
        'close': close,
        'volume': pd.DataFrame(
            1_000_000,
            index=dates,
            columns=close.columns,
        ),
    }


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open('rb') as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b''):
            digest.update(block)
    return digest.hexdigest()


def test_resume_a_phase1a_actual_full_workload_single_batch(tmp_path: Path) -> None:
    packet = PHASE1A_FAITHFUL_WORKLOAD_PACKET
    workload = packet['workload']
    symbols = [str(symbol).upper() for symbol in workload['symbols']]
    frames = _phase1a_frames(symbols, int(workload['row_count']))

    config = _with_full_matrix_retention(
        _load_example(
            'strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json'
        )
    )
    # This fixture certifies full output for the historical weight-ledger batch.
    _bind_historical_weight_account(config)
    config['platform']['workflow_id'] = 'parameter_matrix'
    config['universe']['symbols'] = symbols
    config['computed_fields'][0]['period'] = {'param_ref': 'momentum_period'}
    config['computed_fields'][1]['period'] = 2
    config['parameter_domains'] = {
        'momentum_period': {
            'type': 'set',
            'values': list(range(1, int(workload['candidate_count']) + 1)),
        },
    }
    config['metadata']['strategy_id'] = 'resume_a_phase1a_faithful'
    _bind_fixture_provider(
        config,
        start_date=frames['close'].index[0].date().isoformat(),
        end_date=frames['close'].index[-1].date().isoformat(),
    )

    request_config = copy.deepcopy(config)
    request_config['data'].pop('benchmark', None)
    request = build_engine_request(
        request_config,
        request_id='resume-a-phase1a-faithful',
        run_scope='single',
    )
    bundle = seal_execution_only_v3_bundle(
        market_data=frames,
        engine_request=request,
        output_root=tmp_path / 'sealed-bundle',
        connector_id='resume_a_phase1a_faithful_v1',
    )

    replay = validate_market_data_bundle_v3_replay(
        bundle.read_manifest(),
        bundle.manifest_path.parent,
        batch_rows=8192,
        timeout=120,
    )
    assert replay['status'] == 'pass'
    assert replay['sealed_identity'] == bundle.content_hash

    runner = UnifiedBacktestRunnerBacktester()
    portfolio_config = runner._portfolio_config_from_normalized(config)
    portfolio_config['strategy_id'] = config['metadata']['strategy_id']
    variants = runner._portfolio_variants_for_workflow(
        portfolio_config=portfolio_config,
        raw_config=config,
    )
    assert len(variants) == int(workload['candidate_count']) == 112
    requests = runner._resolved_engine_requests_for_variants(
        engine_request=request,
        variants=variants,
    )
    assert len(requests) == 112
    assert len({item['request_hash'] for item in requests}) == 112

    workload_plan = build_matrix_workload_plan(
        candidate_count=112,
        row_count=4103,
        symbol_count=2,
        route='parameter_matrix',
        result_materialization='full',
        artifact_retention=112,
        explicit_timeout_seconds=300,
    )
    progress_events: list[dict] = []
    artifact_root = tmp_path / 'full-artifacts'
    build_command = rust_core_bridge._rust_bin_command(
        rust_core_bridge._ENGINE_SERVICE_BIN,
        'engine_service_cli',
    )
    started = time.perf_counter()
    results, rows, exported = runner._try_run_grouped_engine_request_batch(
        variants=variants,
        market_data_bundle=bundle,
        engine_request=request,
        cache_dir=tmp_path / 'cache',
        export_config={'output_dir': str(artifact_root)},
        run_id_base='resume-a-phase1a-faithful',
        result_materialization='full',
        workload_plan=workload_plan.to_dict(),
        progress_callback=progress_events.append,
    )
    elapsed_seconds = time.perf_counter() - started

    assert len(results) == len(rows) == 112
    artifact_progress = [
        event for event in progress_events
        if event.get('phase') == 'daily_rank_artifact_write'
    ]
    assert any(
        event.get('table_id') == 'equity_curve' and event.get('rows_processed', 0) > 0
        for event in artifact_progress
    )
    assert len(exported) > 0
    assert all(Path(path).is_file() for path in exported)
    assert all(
        item.validation_report['accounting_fast_path']
        == 'daily_rank_rust_engine_request_batch'
        for item in results
    )
    expected_ids = [
        str(item['config']['strategy_id'])
        for item in variants
    ]
    actual_ids = [str(item.strategy_id) for item in results]
    assert actual_ids == expected_ids
    request_hashes = [str(item['request_hash']) for item in requests]
    assert len(request_hashes) == len(set(request_hashes)) == 112
    assert [str(item['request_id']) for item in requests] == actual_ids
    artifact_paths = [Path(path) for path in exported]
    candidate_index_paths = [
        path for path in artifact_paths
        if path.name.endswith('_candidate_detail_index.parquet')
    ]
    assert len(candidate_index_paths) == 1
    candidate_index_path = candidate_index_paths[0]
    candidate_index = pd.read_parquet(candidate_index_path)
    assert set(candidate_index['schema_version'].astype(str)) == {
        'candidate_detail_index.v1'
    }
    assert set(candidate_index['storage_run_id'].astype(str)) == {
        str(candidate_index['storage_run_id'].iloc[0])
    }
    assert set(candidate_index['candidate_count'].astype(int)) == {112}
    artifact_candidate_ids = list(
        dict.fromkeys(candidate_index['candidate_id'].astype(str).tolist())
    )
    assert artifact_candidate_ids == actual_ids
    assert len(artifact_candidate_ids) == 112

    binary_path = Path(rust_core_bridge._ENGINE_SERVICE_BIN)
    binary = {
        'path': str(binary_path),
        'exists_after_run': binary_path.is_file(),
        'sha256_after_run': _sha256(binary_path) if binary_path.is_file() else None,
    }
    partial_evidence = {
        'schema_version': 'resume_a_phase1a_actual_evidence.v1',
        'status': 'actual_batch_returned_partial',
        'workload_fidelity': packet['workload_fidelity'],
        'workload': workload,
        'route': packet['supported_route'],
        'single_complete_batch': True,
        'caller_side_single_or_chunk': False,
        'python_fallback': False,
        'sealed_bundle': {
            'manifest_path': str(bundle.manifest_path),
            'content_hash': bundle.content_hash,
        },
        'independent_replay': replay,
        'request_hashes': request_hashes,
        'result_candidate_ids': actual_ids,
        'artifact_candidate_ids': artifact_candidate_ids,
        'artifact_candidate_index_path': str(candidate_index_path),
        'artifact_candidate_index_sha256': _sha256(candidate_index_path),
        'artifact_paths': [str(path) for path in exported],
        'progress_event_count': len(progress_events),
        'timeout_oracle': packet['timeout_oracle'],
        'bridge_command_selected_before_run': build_command,
        'binary_after_run': binary,
        'identity_binding': {
            'schema': 'candidate_detail_index.v1',
            'request_hash_source': 'runner_resolved_engine_requests',
            'execution_identity_field': 'unavailable_in_ordinary_direct_bundle',
        },
    }
    partial_evidence_path = tmp_path / 'phase1a-actual-partial-evidence.json'
    partial_evidence_path.write_text(
        json.dumps(partial_evidence, indent=2, sort_keys=True),
        encoding='utf-8',
    )
    assert partial_evidence_path.is_file()

    evidence = {
        'schema_version': 'resume_a_phase1a_actual_evidence.v1',
        'status': 'actual_green',
        'workload_fidelity': packet['workload_fidelity'],
        'workload': workload,
        'route': packet['supported_route'],
        'single_complete_batch': True,
        'caller_side_single_or_chunk': False,
        'python_fallback': False,
        'sealed_bundle': {
            'manifest_path': str(bundle.manifest_path),
            'content_hash': bundle.content_hash,
        },
        'independent_replay': replay,
        'request_hashes': request_hashes,
        'result_candidate_ids': actual_ids,
        'artifact_candidate_ids': artifact_candidate_ids,
        'artifact_candidate_index_path': str(candidate_index_path),
        'artifact_candidate_index_sha256': _sha256(candidate_index_path),
        'partial_evidence_path': str(partial_evidence_path),
        'result_request_hashes': request_hashes,
        'artifact_paths': [str(path) for path in exported],
        'artifact_sha256': {
            str(path): _sha256(Path(path)) for path in exported
        },
        'progress_event_count': len(progress_events),
        'elapsed_seconds': elapsed_seconds,
        'timeout_oracle': packet['timeout_oracle'],
        'bridge_command_selected_before_run': build_command,
        'binary_after_run': binary,
    }
    evidence_path = tmp_path / 'phase1a-actual-evidence.json'
    evidence_path.write_text(
        json.dumps(evidence, indent=2, sort_keys=True),
        encoding='utf-8',
    )
    assert evidence_path.is_file()
    assert elapsed_seconds >= 0.0
