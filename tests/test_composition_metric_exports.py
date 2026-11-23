"""Current metric transport contract; no engine or financial oracle execution."""
import copy
import hashlib
import json
from pathlib import Path
from types import SimpleNamespace

from fastapi import FastAPI
from fastapi.testclient import TestClient
import pytest

from app.api.composition_queries import CompositionQueries
from app.runtime.registry import AppRegistry
from tests.test_composition_analysis_window import _save_parent


@pytest.fixture
def saved(tmp_path, monkeypatch):
    import runtime_transport.rust_core_bridge as bridge

    def forbidden(*args, **kwargs):
        pytest.fail("export attempted Rust execution")

    monkeypatch.setattr(bridge, '_rust_bin_command', forbidden)
    monkeypatch.setattr(bridge, '_run_engine_service_operation', forbidden)
    registry = AppRegistry(tmp_path)
    _save_parent(registry)
    run = 'saved-composition'
    package = registry.result_packages.load_committed(run)
    record, path = registry.result_packages.require_candidate_artifact(
        run, 'composition', {'composition_manifest'}
    )
    manifest = json.loads(path.read_text())
    from app.runtime.composition_service import OUTPUT_ROLES
    import pyarrow as pa
    import pyarrow.parquet as pq
    for role in sorted(OUTPUT_ROLES - set(manifest['artifacts'])):
        table = path.parent / f'{role}.parquet'
        assert not table.exists()
        pq.write_table(pa.Table.from_pylist([{'time_ms': 1000}]), table)
        manifest['artifacts'][role] = {
            'file': table.name, 'content_hash': 'sha256:' + hashlib.sha256(table.read_bytes()).hexdigest(),
            'size_bytes': table.stat().st_size, 'row_count': 1,
        }
        package['artifacts'].append({
            'relative_path': str(table.relative_to(registry.app_paths['root'])),
            'artifact_type': role, 'schema_version': 'strategy_composition_tables.v1', 'row_count': 1,
        })
    raw = (Path(__file__).parents[1] / 'rust/lo2cin4bt_core/src/composition/metric_catalog.rs').read_text()
    catalog = json.loads(raw[raw.index('r#"') + 3:raw.rindex('"#;')])
    assert len(catalog) == 77
    manifest.update(aligned_period={'kind': 'fixed', 'seconds': 1},
                    source_currencies=['USD'], source_file_hashes=['PRIVATE'],
                    metric_definitions={})
    for index, (identity, definition) in enumerate(catalog.items()):
        namespace, key = identity.split('.')
        manifest.setdefault(namespace, {})[key] = {
            'value': None if index % 3 == 0 else index / 100,
            'unavailable_reason': 'insufficient_samples' if index % 3 == 0 else None,
        }
        manifest['metric_definitions'][identity] = {**definition, 'sample_count': index}

    def commit(value):
        path.write_text(json.dumps(value), encoding='utf-8')
        registry.publish_result_package(
            run_id=run, workflow='strategy_composition',
            candidates=[{'candidate_id': 'composition'}],
            artifacts=[{
                'path': registry.app_paths['root'] / row['relative_path'],
                'artifact_type': row['artifact_type'], 'schema_version': row['schema_version'],
                'row_count': row['row_count'], 'candidate_id': 'composition',
            } for row in package['artifacts']],
        )

    commit(manifest)
    from app.api.composition_export_routes import composition_export_router
    app = FastAPI()
    app.include_router(composition_export_router(SimpleNamespace(registry=registry)))
    return TestClient(app), registry, run, manifest, path, commit


def snapshot(root):
    return {str(p.relative_to(root)): (p.stat().st_mtime_ns, hashlib.sha256(p.read_bytes()).hexdigest())
            for p in root.rglob('*') if p.is_file()}


def test_all_metrics_roundtrip_and_repeated_reads_do_not_write(saved):
    client, registry, run, manifest, _, _ = saved
    overview = CompositionQueries(registry).overview(run)
    # Warm metadata is created by fixture publication, before the read snapshot.
    before = snapshot(registry.app_paths['root'])
    for route in ('export', 'ai-readable'):
        for _ in range(2):
            response = client.get(f'/api/app/compositions/{run}/{route}')
            assert response.status_code == 200, response.text
            data = response.json()
            assert len(data['metric_values']) == 77
            assert data['metric_definitions'] == manifest['metric_definitions'] == overview['metric_definitions']
            for identity, value in data['metric_values'].items():
                namespace, key = identity.split('.')
                assert value == manifest[namespace][key] == overview[namespace][key]
            assert data['effective_window']['start_time_ms'] == manifest['start_time_ms']
            assert data['identities'] == manifest['identities']
            assert 'PRIVATE' not in response.text
            assert str(registry.app_paths['root']) not in response.text
            assert 'source_file_hashes' not in data and 'artifacts' not in data
            assert response.headers['cache-control'] == 'no-store'
            if route == 'export':
                assert 'attachment;' in response.headers['content-disposition']
    assert snapshot(registry.app_paths['root']) == before


def test_composition_metric_export_v2_preserves_benchmark_public_schema(saved):
    client, registry, run, manifest, path, _ = saved
    import pyarrow as pa
    import pyarrow.parquet as pq

    # Turn the committed fixture into the smallest valid v2 package while
    # keeping the source fixture shared with the v1/23A export checks.
    period_path = path.parent / 'composition_period_cash_attribution.parquet'
    pq.write_table(pa.Table.from_pylist([{'time_ms': 1000}]), period_path)
    period_record = {
        'file': period_path.name,
        'content_hash': 'sha256:' + hashlib.sha256(period_path.read_bytes()).hexdigest(),
        'size_bytes': period_path.stat().st_size,
        'row_count': 1,
    }
    manifest['schema_version'] = 'strategy_composition_bundle.v2'
    manifest['metric_contract_version'] = 'composition_metrics.v2+analysis_mar.v1'
    manifest.update(
        execution_mode='reconfigure_new',
        boundary_trade_policy='entry_time_strictly_after_first_effective_row.v1',
        calculation={'schema_version': 'strategy_composition_analysis.v2'},
        requested_window={'start_time_ms': 1000, 'end_time_ms': 4000},
        effective_window={'start_time_ms': 1000, 'end_time_ms': 4000},
        initial_allocation_fee_policy='no_initial_allocation_fee',
    )
    manifest.pop('cash_attribution', None)
    manifest.pop('trade_statistics', None)
    manifest['metric_definitions'] = {
        identity: definition for identity, definition in manifest['metric_definitions'].items()
        if not identity.startswith(('cash_attribution.', 'trade_statistics.'))
    }
    manifest['artifacts']['composition_period_cash_attribution'] = period_record
    definition = copy.deepcopy(manifest['metric_definitions']['metrics.total_return'])
    from app.api.composition_exports import METRIC_KEYS
    for namespace, keys in {
        'metrics': ('downside_risk_mar_configured', 'annualized_downside_risk_mar_configured', 'sortino_mar_configured'),
        'analysis_cash_attribution': tuple(METRIC_KEYS['cash_attribution']),
        'analysis_trade_statistics': tuple(METRIC_KEYS['trade_statistics']),
    }.items():
        section = manifest.setdefault(namespace, {})
        for key in keys:
            section[key] = {'value': 0.0, 'unavailable_reason': None}
            manifest['metric_definitions'][f'{namespace}.{key}'] = copy.deepcopy(definition)
    manifest['benchmark_contract_version'] = 'composition_benchmark_comparison.v1'
    manifest['benchmark'] = {
        'selection': {
            'kind': 'passive_total_return_price',
            'benchmark_id': 'benchmark-retained-opaque',
            'attestation_content_hash': 'sha256:' + 'a' * 64,
        },
        'comparison': {
            'schema_version': 'composition_benchmark_comparison.v1',
            'metrics': {'benchmark_passive.total_return.v1': {'value': 0.12, 'unavailable_reason': None}},
            'metric_definitions': {'benchmark_passive.total_return.v1': {'unit': 'ratio'}},
            'sample_counts': {'benchmark_passive.total_return.v1': 3},
            'n_portfolio_intervals': 3,
            'n_paired_intervals': 3,
            'n_dropped_intervals': 0,
            'paired_contiguous': True,
            'complete_window_coverage': True,
            'paired_elapsed_ms': 3000,
        },
        'legacy_slot_applicability': {
            'metrics.bah_total_return': {
                'applicable': True,
                'versioned_metric': 'benchmark_passive.total_return.v1',
            },
        },
        # These fields are retained in the committed manifest for audit and
        # publication verification, but are not part of the public export.
        'consumed_hashes': {'D:/private/benchmark/attestation.json': 'sha256:' + 'b' * 64},
        'receipt': {'receipt_id': 'receipt-internal', 'provenance_refs': ['D:/private/provenance.json']},
        'registry_control': {'registry_root': 'D:/private/benchmark_evidence_registry', 'allow_synthetic': True},
        'test_flag': True,
    }
    package = registry.result_packages.load_committed(run)
    package['artifacts'].append({
        'relative_path': str(period_path.relative_to(registry.app_paths['root'])),
        'artifact_type': 'composition_period_cash_attribution',
        'schema_version': 'strategy_composition_tables.v1',
        'row_count': 1,
    })

    def commit_v2(value):
        path.write_text(json.dumps(value), encoding='utf-8')
        registry.publish_result_package(
            run_id=run,
            workflow='strategy_composition',
            candidates=[{'candidate_id': 'composition'}],
            artifacts=[{
                'path': registry.app_paths['root'] / row['relative_path'],
                'artifact_type': row['artifact_type'],
                'schema_version': value['schema_version'] if row['artifact_type'] == 'composition_manifest' else row['schema_version'],
                'row_count': row['row_count'],
                'candidate_id': 'composition',
            } for row in package['artifacts']],
        )

    commit_v2(manifest)
    before = snapshot(registry.app_paths['root'])
    for route in ('export', 'ai-readable'):
        response = client.get(f'/api/app/compositions/{run}/{route}')
        assert response.status_code == 200, response.text
        data = response.json()
        assert data['benchmark_contract_version'] == 'composition_benchmark_comparison.v1'
        assert data['benchmark'] == {
            'selection': manifest['benchmark']['selection'],
            'comparison': manifest['benchmark']['comparison'],
            'legacy_slot_applicability': manifest['benchmark']['legacy_slot_applicability'],
        }
        for private in ('consumed_hashes', 'receipt', 'registry_control', 'test_flag'):
            assert private not in data['benchmark']
        for private in ('D:/private', 'benchmark_evidence_registry', 'receipt-internal', 'provenance.json'):
            assert private not in response.text
        assert 'metric_contract_version' in data
    assert snapshot(registry.app_paths['root']) == before


@pytest.mark.parametrize('defect', ['corrupt', 'missing', 'version', 'metric', 'definition', 'namespace', 'path', 'null_reason', 'nan', 'sample', 'config', 'identity'])
def test_fail_closed(saved, defect):
    client, _, run, original, path, commit = saved
    changed = copy.deepcopy(original)
    if defect == 'corrupt':
        path.write_bytes(b'{}')
    elif defect == 'missing':
        path.rename(path.with_suffix('.preserved'))
    else:
        if defect == 'version':
            changed['metric_contract_version'] = 'composition_metrics.v999'
        elif defect == 'metric':
            del changed['metrics']['total_return']
        elif defect == 'definition':
            del changed['metric_definitions']['metrics.total_return']['sample_count']
        elif defect == 'namespace':
            changed['future_metrics'] = {'extra': {'value': 1, 'unavailable_reason': None}}
        elif defect == 'null_reason':
            changed['metrics']['total_return']['unavailable_reason'] = None
        elif defect == 'nan':
            changed['metrics']['cagr']['value'] = float('nan')
        elif defect == 'sample':
            changed['metric_definitions']['metrics.total_return']['sample_count'] = -1
        elif defect == 'config':
            changed['config']['schema_version'] = 'strategy_composition_analysis.v2'
        elif defect == 'identity':
            del changed['identities'][0]['data_version']
        else:
            changed['metric_definitions']['metrics.total_return']['producer'] = 'D:/private/secret.py'
        commit(changed)
    for route in ('export', 'ai-readable'):
        response = client.get(f'/api/app/compositions/{run}/{route}')
        assert response.status_code in (409, 422)
        assert response.json()['error']['code'].startswith('composition_export_')
        assert 'private' not in response.text and str(path) not in response.text


@pytest.mark.parametrize('route', ['export', 'ai-readable'])
def test_export_manifest_hash_is_exact_committed_file_hash(saved, route):
    client, registry, run, manifest, path, commit = saved
    record, _ = registry.result_packages.require_candidate_artifact(run, 'composition', {'composition_manifest'})
    expected = 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()
    assert expected == record['content_hash']
    response = client.get(f'/api/app/compositions/{run}/{route}')
    assert response.status_code == 200
    assert response.json()['manifest_content_hash'] == expected
    # Whitespace is part of the committed file identity, unlike canonical JSON.
    manifest['metrics']['cagr']['value'] = 0.25
    commit(manifest)
    updated = 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()
    assert updated != expected
    response = client.get(f'/api/app/compositions/{run}/{route}')
    assert response.json()['manifest_content_hash'] == updated
    canonical = 'sha256:' + hashlib.sha256(json.dumps(manifest, sort_keys=True, separators=(',', ':')).encode()).hexdigest()
    assert updated != canonical


@pytest.mark.parametrize('route', ['export', 'ai-readable'])
@pytest.mark.parametrize('value', [10**400, -(10**400)])
def test_huge_metric_integer_is_typed_rejection(saved, route, value):
    client, _, run, manifest, _, commit = saved
    manifest['metrics']['cagr']['value'] = value
    commit(manifest)
    response = client.get(f'/api/app/compositions/{run}/{route}')
    assert response.status_code == 422
    assert response.json()['error']['code'] == 'composition_export_invalid'


@pytest.mark.parametrize('sample_index', range(5))
def test_frozen_actual_manifest_exports(sample_index, monkeypatch):
    import os
    import runtime_transport.rust_core_bridge as bridge
    freeze_path = os.environ.get('LO2CIN4BT_ANALYSIS_FREEZE')
    if not freeze_path:
        pytest.skip('Actual frozen evidence path must be supplied for runtime-sample transport checks')
    freeze = json.loads(Path(freeze_path).read_text(encoding='utf-8'))
    sample = freeze['samples'][sample_index]
    raw = Path(sample['path']).read_bytes()
    assert hashlib.sha256(raw).hexdigest() == sample['sha256']
    overview = json.loads(raw)
    proof = json.loads(Path(freeze['actual_evidence'][0]).read_text(encoding='utf-8'))
    registry = AppRegistry(Path(proof['scratch']))
    def forbidden(*args, **kwargs):
        pytest.fail('Actual-sample read attempted Rust execution')
    monkeypatch.setattr(bridge, '_run_engine_service_operation', forbidden)
    monkeypatch.setattr(bridge, '_rust_bin_command', forbidden)
    from app.api.composition_export_routes import composition_export_router
    app = FastAPI()
    app.include_router(composition_export_router(SimpleNamespace(registry=registry)))
    before = snapshot(registry.app_paths['root'])
    with TestClient(app) as client:
        for route in ('export', 'ai-readable'):
            response = client.get(f"/api/app/compositions/{overview['run_id']}/{route}")
            assert response.status_code == 200, response.text
            payload = response.json()
            assert payload['metric_definitions'] == overview['metric_definitions']
            assert len(payload['metric_values']) == len(overview['metric_definitions'])
            for key, value in payload['metric_values'].items():
                namespace, name = key.split('.')
                assert value == overview[namespace][name]
            if overview['schema_version'] != 'strategy_composition_bundle.v1':
                for key in ('execution_mode','requested_window','effective_window','calculation','boundary_trade_policy'):
                    assert payload[key] == overview[key]
                assert not any(key.startswith('cash_attribution.') for key in payload['metric_values'])
            if overview.get('execution_mode') == 'analyze_saved':
                assert payload['parent'] == overview['parent']
                assert payload['normalization'] == overview['normalization']
            assert 'parent_package' not in payload and 'consumed_parent_roles' not in payload
            record, path = registry.result_packages.require_candidate_artifact(overview['run_id'], 'composition',
                {'composition_analysis_manifest' if overview.get('execution_mode') == 'analyze_saved' else 'composition_manifest'})
            assert payload['manifest_content_hash'] == record['content_hash'] == 'sha256:' + hashlib.sha256(path.read_bytes()).hexdigest()
    assert snapshot(registry.app_paths['root']) == before
