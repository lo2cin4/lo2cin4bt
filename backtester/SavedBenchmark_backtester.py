"""CONFIG-driven native benchmark for an immutable saved primary; never runs primary."""
from __future__ import annotations

import argparse
import copy
import hashlib
import json
from pathlib import Path

from runtime_contracts.windows_path_io import io_path, read_text


def digest(path):
    return 'sha256:' + hashlib.sha256(Path(io_path(path)).read_bytes()).hexdigest()


def identity_hash(value):
    return hashlib.sha256(json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()).hexdigest()


def relation_run_id(run_id, candidate_id, result_hash):
    return 'benchmark_relation_' + identity_hash([run_id, candidate_id, result_hash])


def financial_terms(request):
    terms = copy.deepcopy(request['simulation']['perpetual_execution_spec'])
    for key in ('candidate_id', 'execution_id', 'strategy_id'):
        terms['account']['identity'].pop(key, None)
    simulation = request['simulation']
    return dict(execution_spec=terms, fill_model=simulation['fill_model'],
                account=simulation['account'], venue=simulation['venue'], clock=simulation['clock'],
                risk_caps={k:v for k,v in simulation['risk'].items() if k not in ('allow_short','long_short')},
                symbols=request['data_requirements']['symbols'], stream_binding=request['strategy']['stream_binding'])


def prepare_saved_benchmark(registry, run_id, candidate_id, declaration=None):
    from backtester.EngineRequest_backtester import build_engine_request, validate_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    from backtester.PerpetualResult_backtester import publication_artifacts
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_BIN

    declaration = declaration or {'kind': 'buy_and_hold'}
    if declaration != {'kind': 'buy_and_hold'}:
        raise ValueError('saved benchmark: unsupported declaration')
    store = registry.result_packages
    store.require_candidate(run_id, candidate_id)
    _, native_path = store.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
    native_record = store.verify_artifact_path(run_id, native_path)
    native = json.loads(read_text(native_path, encoding='utf-8'))
    if native.get('candidate_id') != candidate_id or native.get('result_materialization', 'full') != 'full':
        raise ValueError('saved benchmark: full primary identity required')
    snapshot = registry.resolve_run_paths(run_id)['snapshot_dir']
    canonical_path = Path(native_path).parent / 'canonical_result_bundle.json'
    store.verify_artifact_path(run_id, canonical_path)
    canonical = json.loads(read_text(canonical_path, encoding='utf-8'))
    selected = [c for c in canonical['candidates'] if c['strategy_id'] == candidate_id]
    if len(selected) != 1:
        raise ValueError('saved benchmark: primary candidate binding is not unique')
    report = selected[0]['run_validation']['result_validation']
    publication_artifacts(native, report, Path(native_path).parent.parent)
    entry = registry.load_registry_entry(run_id)
    collections = [a for a in store.load_committed(run_id)['artifacts'] if a['artifact_type'] == 'engine_request_collection.v2']
    local = [a for a in collections if (registry.app_paths['root'] / a['relative_path']).parent == Path(native_path).parent]
    selected_collections = local or collections
    if len(selected_collections) != 1:
        raise ValueError('saved benchmark: indexed primary request collection is not unique')
    collection = registry.app_paths['root'] / selected_collections[0]['relative_path']
    collection.resolve().relative_to(snapshot.resolve())
    store.verify_artifact_path(run_id, collection)
    if Path(io_path(collection)).stat().st_size > 32 * 1024 * 1024:
        raise ValueError('saved benchmark: request collection exceeds budget')
    requests = json.loads(read_text(collection, encoding='utf-8'))
    matches = [r for r in requests if r['strategy']['strategy_id'] == candidate_id and r['request_hash'] == native['request_hash']]
    if len(matches) != 1:
        raise ValueError('saved benchmark: primary request binding differs')
    primary = matches[0]
    validate_engine_request(primary)
    if native['execution_spec'] != primary['simulation']['perpetual_execution_spec']:
        raise ValueError('saved benchmark: primary account terms differ')
    timing = native['summary']['display_timing']
    window = dict(history_start=timing['history_start'], start=timing['effective_score_start'], end=timing['effective_score_end'])
    if (timing['request_hash'] != primary['request_hash'] or primary['workflow']['window'] != window):
        raise ValueError('saved benchmark: formal primary window binding differs')
    source_hash = native['source_content_hash']
    manifest_path = snapshot / 'market_data_bundle' / native['source_bundle_id'] / 'manifest.json'
    bundle = MarketDataBundleV3.open(io_path(manifest_path))
    manifest = bundle.read_manifest()
    if manifest['bundle_id'] != native['source_bundle_id'] or manifest['seal']['content_hash'] != source_hash:
        raise ValueError('saved benchmark: sealed source differs')
    config_path = snapshot / 'run_config.json'
    config = json.loads(read_text(config_path, encoding='utf-8-sig'))
    if ('perpetual_execution_config' not in config['simulation'] or len(config['universe']['symbols']) != 1):
        raise ValueError('saved benchmark: stage one supports single-symbol perpetual only')
    config = copy.deepcopy(config)
    config['data'].pop('tradable_benchmark', None)
    config['platform']['workflow_id'] = 'single_backtest'
    config['data']['evaluation_window'] = dict(history_start=window['history_start'], score_start=window['start'], score_end=window['end'])
    # Canonical acquisition dates retain the saved exclusive source end;
    # score_end is inclusive and must not replace that acquisition boundary.
    config['data']['start_date'] = config['data']['start_date'].split('T')[0]
    config['data']['end_date'] = config['data']['end_date'].split('T')[0]
    config['parameter_domains'] = {}
    config['computed_fields'] = [dict(name='hold_decision', op='transform.where', source='close', condition='gt', value=0, true_value=1, false_value=1)]
    if primary['simulation']['fill_model']['execution_model'] == 'perpetual_ioc_bar_open.v1':
        config['signals'] = {'position_decision': dict(field='hold_decision', kind='long_flat', missing='no_action', positive='long', negative='flat', zero='no_action', same_target_policy='hold_until_change')}
        config['allocation'].pop('short_weight', None)
    else:
        config['signals'] = {'entry': dict(field='hold_decision', op='gt', value=0), 'exit': dict(field='hold_decision', op='lt', value=0)}
    config['risk']['allow_short'] = False
    config['risk']['long_short'] = 'long_only'
    engine_hash = digest(_ENGINE_SERVICE_BIN)
    terms = financial_terms(primary)
    signature = identity_hash(dict(kind=declaration, source_bundle_id=native['source_bundle_id'], source_content_hash=source_hash,
                                   window=window, terms=terms, engine_sha256=engine_hash))
    config['metadata']['strategy_id'] = 'benchmark_hold_' + signature[:24]
    request = build_engine_request(config, request_id='benchmark_hold_' + signature[:24], run_scope='single', window=window)
    if financial_terms(request) != terms:
        raise ValueError('saved benchmark: derived financial terms differ')
    preflight_execution_capability(request, candidate_count=1, requested_materialization='full')
    baseline_run = 'benchmark_' + signature
    primary_binding = dict(run_id=run_id, candidate_id=candidate_id, request_hash=primary['request_hash'], result_hash=report['result_hash'],
                           native_result_path=str(native_path), native_file_sha256=native_record['content_hash'])
    immutable = {str(store.commit_path(run_id)): digest(store.commit_path(run_id)), str(native_path): digest(native_path),
                 str(collection): digest(collection), str(canonical_path): digest(canonical_path), str(config_path): digest(config_path)}
    return dict(schema_version='saved_benchmark_plan.v1', signature=signature, baseline_run_id=baseline_run,
                relation_run_id=relation_run_id(run_id, candidate_id, report['result_hash']), primary=primary_binding,
                source_bundle_id=native['source_bundle_id'], source_content_hash=source_hash,
                manifest_path=str(manifest_path), manifest_sha256=digest(manifest_path), window=window,
                terms=terms, engine_sha256=engine_hash, primary_engine_sha256=(entry.get('immutable_provenance') or {}).get('native_sha256'),
                request=request, config=config, immutable_primary_files=immutable,
                output_root=str(registry.app_paths['root'] / 'run_snapshots' / baseline_run / 'managed_artifacts' / 'benchmark_accounts'),
                expected_execute_candidate_ids=[request['strategy']['strategy_id']], primary_execute=False)


def _record(path, role, candidate_id=''):
    from app.runtime.result_package import ResultPackageStore
    path = Path(path)
    schema = role
    if path.suffix == '.json':
        value = json.loads(read_text(path, encoding='utf-8'))
        if isinstance(value, dict):
            schema = value.get('schema_version') or role
    return dict(path=str(path), artifact_type=role, schema_version=schema, candidate_id=candidate_id,
                row_count=ResultPackageStore.count_rows(path))


def _execute_and_publish(registry, plan):
    from backtester.PerpetualBenchmark_backtester import execute_benchmark_account
    from backtester.PerpetualResult_backtester import publication_artifacts
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    manifest_path = Path(plan['manifest_path'])
    if digest(manifest_path) != plan['manifest_sha256']:
        raise ValueError('saved benchmark: source binding changed')
    manifest = json.loads(read_text(manifest_path, encoding='utf-8'))
    result, validation, owner, _ = execute_benchmark_account(plan['request'], manifest, manifest_path.parent,
        plan['output_root'], _ENGINE_SERVICE_CLIENT, idle_allowance=120)
    candidate_id, entries = publication_artifacts(result, validation, Path(plan['output_root']))
    records = [_record(path, role, candidate_id) for path, role in entries.items()]
    records.extend([_record(owner / 'bound_benchmark_request.json', 'engine_request.v2'),
                    _record(owner / 'mandatory_validation.json', 'mandatory_validation.v1')])
    registry.result_packages.publish(run_id=plan['baseline_run_id'], workflow='single_backtest',
        candidates=[dict(candidate_id=candidate_id)], artifacts=records)
    return dict(run_id=plan['baseline_run_id'], candidate_id=candidate_id, request_hash=result['request_hash'],
                result_hash=validation['result_hash'], native_result_path=str(owner / 'perpetual_backtest_result.v1.json'))


def _check_primary(plan):
    for name, expected in plan.get('immutable_primary_files', {}).items():
        if digest(name) != expected:
            raise ValueError('saved benchmark: immutable primary binding changed')


def produce_prepared(registry, plan):
    """Serialize one baseline signature; committed reuse never dispatches an engine."""
    from app.runtime.artifact_coordination import coordinate
    store = registry.result_packages
    app_root = registry.app_paths['root']
    with coordinate(app_root, plan['baseline_run_id'], 'projection'):
        _check_primary(plan)
        link = plan['relation_run_id']
        if store.commit_path(link).exists():
            record, path = store.require_candidate_artifact(link, plan['primary']['candidate_id'], ('tradable_benchmark_relation.v1',))
            store.verify_artifact_path(link, path)
            relation = json.loads(read_text(path, encoding='utf-8'))
            if relation['primary'] != plan['primary'] or relation['signature'] != plan['signature']:
                raise ValueError('saved benchmark: relation binding differs')
            _verify_baseline(registry, relation['benchmark'], plan)
            return dict(reused=True, relation_run_id=link, relation=relation)
        if store.commit_path(plan['baseline_run_id']).exists():
            _, path = store.require_candidate_artifact(plan['baseline_run_id'], plan['request']['strategy']['strategy_id'], ('perpetual_backtest_result.v1',))
            store.verify_artifact_path(plan['baseline_run_id'], path)
            native = json.loads(read_text(path, encoding='utf-8'))
            validation_path = Path(path).parent / 'mandatory_validation.json'
            store.verify_artifact_path(plan['baseline_run_id'], validation_path)
            validation = json.loads(read_text(validation_path, encoding='utf-8'))
            benchmark = dict(run_id=plan['baseline_run_id'], candidate_id=native['candidate_id'], request_hash=native['request_hash'],
                result_hash=validation['result_hash'], native_result_path=str(path))
            reused = True
        else:
            benchmark = _execute_and_publish(registry, plan)
            reused = False
        _check_primary(plan)
        _verify_baseline(registry, benchmark, plan)
        relation = dict(schema_version='tradable_benchmark_relation.v1', kind='buy_and_hold', signature=plan['signature'],
                        primary=plan['primary'], benchmark=benchmark, source_bundle_id=plan['source_bundle_id'],
                        source_content_hash=plan['source_content_hash'], window=plan['window'], status='validated_account_saved')
        root = app_root / 'run_snapshots' / link / 'managed_artifacts' / 'benchmark_accounts'
        root.mkdir(parents=True, exist_ok=False)
        path = root / 'parent_relation.json'
        with path.open('x', encoding='utf-8') as stream:
            json.dump(relation, stream, indent=2)
        store.publish(run_id=link, workflow='benchmark_relation', candidates=[dict(candidate_id=plan['primary']['candidate_id'])],
                      artifacts=[_record(path, 'tradable_benchmark_relation.v1', plan['primary']['candidate_id'])])
        return dict(reused=reused, relation_run_id=link, relation=relation)


def _verify_baseline(registry, binding, plan):
    if (binding['run_id'] != plan['baseline_run_id'] or binding['candidate_id'] != plan['request']['strategy']['strategy_id']
            or binding['request_hash'] != plan['request']['request_hash']):
        raise ValueError('saved benchmark: account binding differs')
    from backtester.PerpetualResult_backtester import publication_artifacts
    store = registry.result_packages
    native_path = Path(binding['native_result_path'])
    native_path.resolve().relative_to((registry.app_paths['root'] / 'run_snapshots' / binding['run_id']).resolve())
    record = store.verify_artifact_path(binding['run_id'], native_path)
    if record['artifact_type'] != 'perpetual_backtest_result.v1':
        raise ValueError('saved benchmark: native artifact binding differs')
    request_path, validation_path = native_path.parent / 'bound_benchmark_request.json', native_path.parent / 'mandatory_validation.json'
    store.verify_artifact_path(binding['run_id'], request_path)
    store.verify_artifact_path(binding['run_id'], validation_path)
    native = json.loads(read_text(native_path, encoding='utf-8'))
    request = json.loads(read_text(request_path, encoding='utf-8'))
    validation = json.loads(read_text(validation_path, encoding='utf-8'))
    if (request != plan['request'] or native['candidate_id'] != binding['candidate_id']
            or native['request_hash'] != binding['request_hash'] or validation['result_hash'] != binding['result_hash']
            or native['source_bundle_id'] != plan['source_bundle_id'] or native['source_content_hash'] != plan['source_content_hash']
            or native['execution_spec'] != request['simulation']['perpetual_execution_spec']):
        raise ValueError('saved benchmark: request/result/validation/source/terms binding differs')
    publication_artifacts(native, validation, native_path.parent.parent)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--candidate-id', required=True)
    parser.add_argument('--execute', action='store_true', help='Run only the benchmark; default is dry-run.')
    parser.add_argument('--declaration', default='{"kind":"buy_and_hold"}')
    args = parser.parse_args()
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(Path(__file__).resolve().parents[1])
    plan = prepare_saved_benchmark(registry, args.run_id, args.candidate_id, json.loads(args.declaration))
    output = produce_prepared(registry, plan) if args.execute else plan
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
