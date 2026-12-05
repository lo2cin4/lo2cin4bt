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


def saved_canonical_path(registry, run_id):
    store = registry.result_packages
    records = [a for a in store.load_committed(run_id)['artifacts']
               if a['artifact_type'] == 'canonical_result_bundle_json']
    if len(records) != 1:
        raise ValueError('saved benchmark: committed canonical must be unique')
    path = registry.app_paths['root'] / records[0]['relative_path']
    path.resolve().relative_to(registry.resolve_run_paths(run_id)['snapshot_dir'].resolve())
    store.verify_artifact_path(run_id, path)
    return path


def financial_terms(request):
    simulation = request['simulation']
    terms = copy.deepcopy(simulation.get('perpetual_execution_spec') or simulation['cash_quantity_capability'])
    if 'perpetual_execution_spec' in simulation:
        for key in ('candidate_id', 'execution_id', 'strategy_id'):
            terms['account']['identity'].pop(key, None)
    result = dict(execution_spec=terms, fill_model=simulation['fill_model'],
                account=simulation['account'], venue=simulation['venue'], clock=simulation['clock'],
                risk_caps={k:v for k,v in simulation['risk'].items() if k not in ('allow_short','long_short')},
                symbols=request['data_requirements']['symbols'], stream_binding=request['strategy']['stream_binding'])
    if 'cash_quantity_capability' in simulation:
        result['instrument_terms'] = simulation['instrument_terms']
    return result


def prepare_saved_benchmark(registry, run_id, candidate_id, declaration=None, source_run_id=None, *, acquire_source=None):
    from backtester.EngineRequest_backtester import build_engine_request, validate_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    from backtester.PerpetualResult_backtester import publication_artifacts
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_BIN

    declaration = {'kind': 'buy_and_hold'} if declaration is None else copy.deepcopy(declaration)
    from backtester.PerpetualBenchmark_backtester import validate_declaration
    config_path = registry.resolve_run_paths(run_id)['snapshot_dir'] / 'run_config.json'
    context_path = config_path.parent / 'wfa_source_context.json'
    if context_path.is_file():
        registry.result_packages.verify_artifact_path(run_id, context_path)
        context = json.loads(read_text(context_path, encoding='utf-8'))
        admission_config = copy.deepcopy(context.get('normalized_strategy_run') or {})
        if context.get('tradable_benchmark') != declaration or (admission_config.get('data') or {}).get('tradable_benchmark') != declaration:
            raise ValueError('saved cash benchmark: WFA source declaration differs')
        from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
        admission_config = normalize_strategy_run_config(admission_config)
    else:
        admission_config = copy.deepcopy(json.loads(read_text(config_path, encoding='utf-8-sig')))
        admission_config.setdefault('data', {})['tradable_benchmark'] = declaration
    validate_declaration(admission_config)
    if any(a['artifact_type'] == 'cash_valuation_result.v1' and a.get('candidate_id') == candidate_id
           for a in registry.result_packages.load_committed(run_id)['artifacts']):
        if acquire_source is None:
            return _prepare_saved_cash(registry, run_id, candidate_id, declaration, source_run_id)
        return _prepare_saved_cash(registry, run_id, candidate_id, declaration, source_run_id, acquire_source=acquire_source)
    if 'execution_policy' not in declaration and declaration != {'kind': 'buy_and_hold'}:
        raise ValueError('saved benchmark: unsupported declaration')
    store = registry.result_packages
    store.require_candidate(run_id, candidate_id)
    _, native_path = store.require_candidate_artifact(run_id, candidate_id, ('perpetual_backtest_result.v1',))
    native_record = store.verify_artifact_path(run_id, native_path)
    native = json.loads(read_text(native_path, encoding='utf-8'))
    if native.get('candidate_id') != candidate_id or native.get('result_materialization', 'full') != 'full':
        raise ValueError('saved benchmark: full primary identity required')
    snapshot = registry.resolve_run_paths(run_id)['snapshot_dir']
    canonical_path = saved_canonical_path(registry, run_id)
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
    wfa_manifest = _cash_wfa_parent_manifest(registry, store, run_id, native, snapshot)
    if wfa_manifest is not None:
        if not context_path.is_file():
            raise ValueError('saved benchmark: WFA source context missing')
        manifest_path = wfa_manifest
        _validate_wfa_cash_primary_source(context, declaration, primary, manifest_path)
    elif context_path.is_file():
        raise ValueError('saved benchmark: WFA parent source missing')
    bundle = MarketDataBundleV3.open(io_path(manifest_path))
    manifest = bundle.read_manifest()
    if manifest['bundle_id'] != native['source_bundle_id'] or manifest['seal']['content_hash'] != source_hash:
        raise ValueError('saved benchmark: sealed source differs')
    if 'execution_policy' in declaration:
        from backtester.InitialHoldBenchmark_backtester import prepare_initial
        immutable = {str(p): digest(p) for p in (store.commit_path(run_id), native_path, collection, canonical_path, snapshot/'run_config.json')}
        return prepare_initial(registry,run_id,candidate_id,declaration,primary,native,native_path,report,manifest_path,immutable,source_run_id=source_run_id)
    config_path = snapshot / 'run_config.json'
    config = json.loads(read_text(config_path, encoding='utf-8-sig'))
    if ('perpetual_execution_config' not in config['simulation'] or len(config['universe']['symbols']) != 1):
        raise ValueError('saved benchmark: stage one supports single-symbol perpetual only')
    config = copy.deepcopy(config)
    config['data'].pop('tradable_benchmark', None)
    config['platform']['workflow_id'] = 'single_backtest'
    config.get('combo_limits', {}).pop('execution_selection', None)
    config['data'].setdefault('evaluation_policy', dict(contract_version='evaluation-policy.v1',
        start_mode='prehistory' if window['history_start'] < window['start'] else 'cold_start'))
    config['data']['evaluation_window'] = dict(history_start=window['history_start'], score_start=window['start'], score_end=window['end'])
    # Canonical acquisition dates retain the saved exclusive source end;
    # score_end is inclusive and must not replace that acquisition boundary.
    config['data']['start_date'] = config['data']['start_date'].split('T')[0]
    config['data']['end_date'] = config['data']['end_date'].split('T')[0]
    config['parameter_domains'] = {}
    config['computed_fields'] = [dict(name='hold_decision', op='transform.where', source='close', condition='gt', value=0, true_value=1, false_value=1)]
    if 'position_decision' in primary['strategy']['decision_plan']['signals']:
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


def _verified_shared_json(store, run_id, path, common_inputs):
    record, raw = store.read_verified_json_bytes(run_id, path)
    key = ('verified_json', str(Path(path).resolve()), record['content_hash'])
    if common_inputs is not None and key in common_inputs:
        return common_inputs[key]
    value = json.loads(raw.decode('utf-8'))
    if common_inputs is not None:
        common_inputs[key] = value
    return value


def _cash_wfa_parent_manifest(registry, store, run_id, native, snapshot):
    source_ref_path = snapshot / 'wfa_parent_source.json'
    if not source_ref_path.is_file():
        return None
    store.verify_artifact_path(run_id, source_ref_path)
    source_ref = json.loads(read_text(source_ref_path, encoding='utf-8'))
    parent_id = registry.load_registry_entry(run_id).get('parent_run_id')
    if (source_ref.get('schema_version') != 'wfa_parent_source.v1' or not parent_id
            or source_ref.get('parent_run_id') != parent_id
            or source_ref.get('bundle_id') != native['source_bundle_id']
            or source_ref.get('content_hash') != native['source_content_hash']):
        raise ValueError('saved cash benchmark: WFA parent source identity differs')
    parent_root = Path(io_path(registry.resolve_run_paths(parent_id)['snapshot_dir'])).resolve()
    relative = Path(str(source_ref.get('manifest_relative_path') or ''))
    if relative.is_absolute() or '..' in relative.parts:
        raise ValueError('saved cash benchmark: WFA parent source path invalid')
    source_path = parent_root / relative
    if source_path.is_symlink():
        raise ValueError('saved cash benchmark: WFA parent source symlink')
    manifest_path = source_path.resolve(strict=True)
    manifest_path.relative_to(parent_root)
    return manifest_path


def _validate_cash_baseline_window_terms(primary, request, window):
    if primary['workflow'].get('window') != window or request['workflow'].get('window') != window:
        raise ValueError('saved cash benchmark: source window differs')
    if request['workflow'].get('workflow_id') != 'single_backtest' or request['workflow'].get('run_scope') != 'single':
        raise ValueError('saved cash benchmark: separate single hold account required')
    if financial_terms(request) != financial_terms(primary):
        raise ValueError('saved cash benchmark: derived financial terms differ')


def _restore_cash_acquisition_bounds(config, verified_wfa_context, window):
    data = config['data']
    for field in ('start_date', 'end_date'):
        data[field] = data[field].split('T')[0]
    restored_history = window['history_start'] < data['start_date']
    if verified_wfa_context is not None:
        source_data = verified_wfa_context['normalized_strategy_run']['data']
        for field in ('start_date', 'end_date'):
            value = source_data.get(field)
            if not isinstance(value, str) or not value:
                raise ValueError('saved cash benchmark: verified acquisition bounds missing')
            data[field] = value.split('T')[0]
    else:
        data['start_date'] = min(data['start_date'], window['history_start'])
    return restored_history


def _validate_wfa_cash_primary_source(context, declaration, primary, manifest_path):
    from backtester.EngineRequest_backtester import build_engine_request
    from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
    from backtester.PerpetualBenchmark_backtester import primary_config, validate_declaration
    from backtester.StockPriceBasisConfig_backtester import bind_request_source
    if primary['workflow']['run_scope'] != 'validation_test_window':
        raise ValueError('saved cash benchmark: WFA primary must be test window')
    original = copy.deepcopy(context.get('normalized_strategy_run') or {})
    if context.get('tradable_benchmark') != declaration or (original.get('data') or {}).get('tradable_benchmark') != declaration:
        raise ValueError('saved cash benchmark: WFA source declaration differs')
    original = normalize_strategy_run_config(original)
    validate_declaration(original)
    effective = primary_config(original)
    if 'allocation_search' in context:
        from backtester.StrategyRunConfig_backtester import (
            materialize_wfa_allocation_candidate, prepare_wfa_allocation_search,
        )
        template, search = prepare_wfa_allocation_search(effective, context['allocation_search'])
        effective = materialize_wfa_allocation_candidate(
            template, search, primary['workflow']['resolved_parameters'].get('allocation_profile')
        )
    for key in ('execution_selection', 'hard_cap_combos', 'window_cap_combos'):
        effective.get('combo_limits', {}).pop(key, None)
    effective['platform']['workflow_id'] = primary['workflow']['workflow_id']
    rebuilt = build_engine_request(effective, request_id=primary['request_id'], run_scope=primary['workflow']['run_scope'],
        window=primary['workflow']['window'], resolved_parameters=primary['workflow']['resolved_parameters'])
    policy = (primary['simulation'].get('cash_quantity_capability') or {}).get('stock_price_basis_policy')
    if policy:
        bind_request_source(rebuilt, policy, manifest_path)
    if rebuilt != primary:
        raise ValueError('saved cash benchmark: WFA primary differs from validated source')


def _prepare_saved_cash(registry, run_id, candidate_id, declaration, source_run_id, *, derive=True, common_inputs=None, acquire_source=None):
    """Bind the saved native cash account before deriving a single hold request."""
    from backtester.EngineRequest_backtester import build_engine_request, validate_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    from dataloader.market_data_bundle import MarketDataBundleV3
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_BIN
    if declaration.get('kind') != 'buy_and_hold' or set(declaration) - {'kind', 'weights', 'execution_policy'}:
        raise ValueError('saved cash benchmark: unsupported declaration')
    store = registry.result_packages
    store.require_candidate(run_id, candidate_id)
    _, native_path = store.require_candidate_artifact(run_id, candidate_id, ('cash_valuation_result.v1',))
    native_record = store.verify_artifact_path(run_id, native_path)
    native = json.loads(read_text(native_path, encoding='utf-8'))
    snapshot = registry.resolve_run_paths(run_id)['snapshot_dir']
    canonical_path, config_path = snapshot / 'canonical_result_bundle.json', snapshot / 'run_config.json'
    common_inputs = common_inputs if not derive else None
    canonical = _verified_shared_json(store, run_id, canonical_path, common_inputs)
    selected = [c for c in canonical['candidates'] if c['strategy_id'] == candidate_id]
    if len(selected) != 1 or native['candidate_id'] != candidate_id:
        raise ValueError('saved cash benchmark: primary candidate binding differs')
    report = selected[0]['run_validation']['result_validation']
    performance_path = Path(selected[0]['table_paths']['equity_curve']).parent / 'cash_performance.v1.json'
    store.verify_artifact_path(run_id, performance_path)
    performance = json.loads(read_text(performance_path, encoding='utf-8'))
    if performance['result_hash'] != report['result_hash']:
        raise ValueError('saved cash benchmark: primary validation differs')
    manifest_path = snapshot / 'market_data_bundle' / native['source_bundle_id'] / 'manifest.json'
    source_ref_path = snapshot / 'wfa_parent_source.json'
    wfa_manifest = _cash_wfa_parent_manifest(registry, store, run_id, native, snapshot)
    if wfa_manifest is not None:
        manifest_path = wfa_manifest
    manifest_bytes = Path(io_path(manifest_path)).read_bytes()
    bundle_key = ('bundle', str(manifest_path.resolve()), native['source_bundle_id'], native['source_content_hash'])
    cached = common_inputs.get(bundle_key) if common_inputs is not None else None
    if cached is not None and cached[0] == manifest_bytes:
        bundle, manifest = cached[1], cached[2]
    else:
        bundle = MarketDataBundleV3.open(io_path(manifest_path))
        manifest = bundle.read_manifest()
        if Path(io_path(manifest_path)).read_bytes() != manifest_bytes:
            raise ValueError('saved cash benchmark: manifest changed during read')
        if manifest['bundle_id'] != native['source_bundle_id'] or manifest['seal']['content_hash'] != native['source_content_hash']:
            raise ValueError('saved cash benchmark: sealed source differs')
        if common_inputs is not None:
            common_inputs[bundle_key] = (manifest_bytes, bundle, manifest)
    collections = store.matrix_artifacts_by_type(run_id, 'engine_request_collection.v2')
    local = [a for a in collections if (registry.app_paths['root'] / a['relative_path']).parent == Path(native_path).parent]
    chosen = local or collections
    if collections:
        if len(chosen) != 1:
            raise ValueError('saved cash benchmark: request collection is not unique')
        bound_path = registry.app_paths['root'] / chosen[0]['relative_path']
    else:
        bound_path = snapshot / 'bound_engine_request.json'
    Path(io_path(bound_path)).resolve().relative_to(Path(io_path(snapshot)).resolve())
    if bound_path.is_symlink() or not Path(io_path(bound_path)).is_file() or Path(io_path(bound_path)).stat().st_size > 32 * 1024 * 1024:
        raise ValueError('saved cash benchmark: invalid request path or budget')
    if collections:
        saved = _verified_shared_json(store, run_id, bound_path, common_inputs)
    else:
        saved = json.loads(read_text(bound_path, encoding='utf-8'))
    candidates = saved if collections else [saved]
    matches = [r for r in candidates if r['strategy']['strategy_id'] == candidate_id]
    if len(matches) != 1:
        raise ValueError('saved cash benchmark: primary request identity is not unique')
    primary = copy.deepcopy(matches[0])
    original_hash = primary['request_hash']
    if original_hash != native['request_hash']:
        from backtester.EvaluationInterval_backtester import resolve_evaluation_interval, apply_evaluation_interval
        interval = resolve_evaluation_interval(engine_request=primary, manifest=manifest,
            execution_session_labels=bundle.load_execution_timeline()['session_label'].tolist())
        primary = apply_evaluation_interval(primary, interval)
    validate_engine_request(primary)
    if primary['request_hash'] != native['request_hash']:
        raise ValueError('saved cash benchmark: recomputed primary request hash differs')
    window = primary['workflow']['window']
    context_path = snapshot / 'wfa_source_context.json'
    context = None
    if source_ref_path.is_file():
        store.verify_artifact_path(run_id, context_path)
        context = json.loads(read_text(context_path, encoding='utf-8'))
        _validate_wfa_cash_primary_source(context, declaration, primary, manifest_path)
    if window['start'] != native['window_start'] or window['end'] != native['window_end']:
        raise ValueError('saved cash benchmark: formal native period differs')
    if not derive:
        return dict(account_kind='cash', primary_request=primary, window=window,
            primary_performance_path=str(performance_path),
            primary=dict(run_id=run_id,candidate_id=candidate_id,request_hash=primary['request_hash'],
                result_hash=report['result_hash'],native_result_path=str(native_path),native_file_sha256=native_record['content_hash']),
            terms=financial_terms(primary))
    if 'execution_policy' in declaration:
        from backtester.InitialHoldBenchmark_backtester import prepare_initial
        immutable = {str(p): digest(p) for p in (store.commit_path(run_id), native_path, bound_path, canonical_path, config_path, performance_path)}
        if source_ref_path.is_file():
            immutable[str(source_ref_path)] = digest(source_ref_path)
            immutable[str(context_path)] = digest(context_path)
        return prepare_initial(registry,run_id,candidate_id,declaration,primary,native,native_path,report,manifest_path,immutable,performance_path,source_run_id,verified_wfa_context=context,acquire_source=acquire_source)
    config = copy.deepcopy(json.loads(read_text(config_path, encoding='utf-8-sig')))
    config['data'].pop('tradable_benchmark', None)
    config['data']['evaluation_policy'] = dict(contract_version='evaluation-policy.v1',
        start_mode='prehistory' if window['history_start'] < window['start'] else 'cold_start')
    config['simulation']['cash_quantity_capability'] = copy.deepcopy(primary['simulation']['cash_quantity_capability'])
    config['simulation']['instrument_terms'] = copy.deepcopy(primary['simulation']['instrument_terms'])
    config.get('combo_limits', {}).pop('execution_selection', None)
    config['platform']['workflow_id'] = 'single_backtest'
    config['data']['evaluation_window'] = dict(history_start=window['history_start'], score_start=window['start'], score_end=window['end'])
    restored_history = _restore_cash_acquisition_bounds(config, context, window)
    config['parameter_domains'] = {}
    if len(config['universe']['symbols']) == 1:
        if 'weights' in declaration:
            raise ValueError('saved cash benchmark: unexpected single-symbol weights')
        config['computed_fields'] = [dict(name='hold_decision', op='transform.where', source='close', condition='gt', value=0, true_value=1, false_value=1)]
        config['signals'] = {'entry': dict(field='hold_decision', op='gt', value=0), 'exit': dict(field='hold_decision', op='lt', value=0)}
    else:
        weights = declaration.get('weights')
        if (not isinstance(weights, dict) or set(weights) != set(config['universe']['symbols'])
                or any(not isinstance(v, (int, float)) or isinstance(v, bool) or v <= 0 for v in weights.values())
                or abs(sum(weights.values()) - 1) > 1e-12):
            raise ValueError('saved cash benchmark: explicit fully invested initial weights required')
        if config['allocation']['method'] != 'fixed_weights':
            raise ValueError('saved cash benchmark: unsupported allocation recipe')
        config['allocation']['weights'] = copy.deepcopy(weights)
        config['computed_fields'], config['signals'] = [], {}
        config['rebalance'] = {'trigger': {'op': 'calendar.first_session'}}
    terms = financial_terms(primary)
    engine_hash = digest(_ENGINE_SERVICE_BIN)
    signature = identity_hash(dict(kind=declaration, source_bundle_id=native['source_bundle_id'],
        source_content_hash=native['source_content_hash'], window=window, terms=terms, engine_sha256=engine_hash))
    config['metadata']['strategy_id'] = 'benchmark_hold_' + signature[:24]
    request = build_engine_request(config, request_id='benchmark_hold_' + signature[:24], run_scope='single', window=window)
    # Preserve the sealed reference identity despite the authoring history bound.
    if restored_history:
        request['data_requirements'] = copy.deepcopy(primary['data_requirements'])
        request['strategy']['stream_binding'] = copy.deepcopy(primary['strategy']['stream_binding'])
    from backtester.EngineRequest_backtester import engine_request_hash
    request['request_hash'] = engine_request_hash(request)
    validate_engine_request(request)
    _validate_cash_baseline_window_terms(primary, request, window)
    preflight_execution_capability(request, candidate_count=1, requested_materialization='full')
    baseline_run = 'benchmark_' + signature
    entry = registry.load_registry_entry(run_id)
    primary_binding = dict(run_id=run_id, candidate_id=candidate_id, request_hash=primary['request_hash'], result_hash=report['result_hash'],
        native_result_path=str(native_path), native_file_sha256=native_record['content_hash'])
    immutable = {str(p): digest(p) for p in (store.commit_path(run_id), native_path, bound_path, canonical_path, config_path, performance_path)}
    if source_ref_path.is_file():
        immutable[str(source_ref_path)] = digest(source_ref_path)
        immutable[str(context_path)] = digest(context_path)
    return dict(schema_version='saved_benchmark_plan.v1', account_kind='cash', declaration=declaration,
        signature=signature, baseline_run_id=baseline_run,
        relation_run_id=relation_run_id(run_id, candidate_id, report['result_hash']), primary=primary_binding,
        source_bundle_id=native['source_bundle_id'], source_content_hash=native['source_content_hash'],
        manifest_path=str(manifest_path), manifest_sha256=digest(manifest_path), window=window,
        terms=terms, engine_sha256=engine_hash, primary_engine_sha256=(entry.get('immutable_provenance') or {}).get('native_sha256'),
        request=request, primary_request=primary, primary_performance_path=str(performance_path), config=config, immutable_primary_files=immutable,
        primary_request_resolution=dict(saved_request_hash=original_hash, recomputed_request_hash=primary['request_hash'],
            exact_native_match=primary['request_hash'] == native['request_hash']),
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
    result, validation, owner, files = execute_benchmark_account(plan['request'], manifest, manifest_path.parent,
        plan['output_root'], _ENGINE_SERVICE_CLIENT, idle_allowance=120)
    cash = plan.get('account_kind') == 'cash'
    if cash:
        candidate_id = result['candidate_id']
        roles = {'cash_valuation_result.v1.json':'cash_valuation_result.v1',
                 'cash_performance.v1.json':'cash_performance.v1',
                 'bound_benchmark_request.json':'engine_request.v2', 'mandatory_validation.json':'mandatory_validation.v1'}
        records = [_record(path, roles.get(Path(path).name, 'managed_artifact'),
            candidate_id if Path(path).name in roles else '') for path in files]
    else:
        candidate_id, entries = publication_artifacts(result, validation, Path(plan['output_root']))
        records = [_record(path, role, candidate_id) for path, role in entries.items()]
        records.extend([_record(owner / 'bound_benchmark_request.json', 'engine_request.v2'),
                        _record(owner / 'mandatory_validation.json', 'mandatory_validation.v1')])
    registry.result_packages.publish(run_id=plan['baseline_run_id'], workflow='single_backtest',
        candidates=[dict(candidate_id=candidate_id)], artifacts=records)
    return dict(run_id=plan['baseline_run_id'], candidate_id=candidate_id, request_hash=result['request_hash'],
                result_hash=validation['result_hash'], native_result_path=str(owner / ('cash_valuation_result.v1.json' if cash else 'perpetual_backtest_result.v1.json')))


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
            _, path = store.require_candidate_artifact(plan['baseline_run_id'], plan['request']['strategy']['strategy_id'],
                ('cash_valuation_result.v1',) if plan.get('account_kind') == 'cash' else ('perpetual_backtest_result.v1',))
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
        if plan.get('source_contract'):
            relation.update(source_contract=plan['source_contract'],source_run_id=plan['source_run_id'],declaration=plan['declaration'],comparison_terms=plan['comparison_terms'])
            relation['source_bundle_id']=plan['source_contract']['primary']['source_bundle_id']
            relation['source_content_hash']=plan['source_contract']['primary']['source_content_hash']
        if plan.get('account_kind') == 'cash':
            relation.update(account_kind='cash', declaration=plan['declaration'])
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
    Path(io_path(native_path)).resolve().relative_to(Path(io_path(registry.app_paths['root'] / 'run_snapshots' / binding['run_id'])).resolve())
    record = store.verify_artifact_path(binding['run_id'], native_path)
    cash = plan.get('account_kind') == 'cash'
    if record['artifact_type'] != ('cash_valuation_result.v1' if cash else 'perpetual_backtest_result.v1'):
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
            or (not cash and native['execution_spec'] != request['simulation']['perpetual_execution_spec'])):
        raise ValueError('saved benchmark: request/result/validation/source/terms binding differs')
    if cash:
        _verify_saved_cash(registry, binding['run_id'], native_path, request, validation, plan)
    else:
        publication_artifacts(native, validation, native_path.parent.parent)


def _verify_saved_cash(registry, run_id, native_path, request, validation, plan):
    """Recheck the saved native envelope with the existing validators, without execution."""
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult, CashValuationResult
    from utils.filename_utils import artifact_run_id_from_canonical_id
    store = registry.result_packages
    root = Path(plan['output_root'])
    for record in store.load_committed(run_id)['artifacts']:
        store.verify_artifact_path(run_id, registry.app_paths['root'] / record['relative_path'])
    envelope = json.loads(read_text(root / 'benchmark_execution_envelope.json', encoding='utf-8'))
    if envelope['cash_native_validation'] != validation or validation['status'] != 'valid' or validation['errors']:
        raise ValueError('saved cash benchmark: mandatory native validation differs')
    performance = envelope['cash_performance']
    if (performance['result_hash'] != validation['result_hash'] or performance['request_hash'] != request['request_hash']
            or performance['source_content_hash'] != plan['source_content_hash']
            or financial_terms(request) != plan['terms']):
        raise ValueError('saved cash benchmark: native performance/terms differs')
    cid = request['strategy']['strategy_id']
    run = artifact_run_id_from_canonical_id(cid)
    ledger = CashLedgerOnlyResult.from_rust_result(envelope['cash_ledger_result'], expected_candidate_id=cid)
    valuation = CashValuationResult.from_rust_result(envelope['cash_valuation_result'], expected_candidate_id=cid,
        expected_request_id=request['request_id'], expected_request_hash=request['request_hash'],
        expected_source_bundle_id=plan['source_bundle_id'], expected_source_content_hash=plan['source_content_hash'])
    UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=ledger, output_root=root, expected_run_id=run)
    UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(result=valuation, output_root=root, expected_run_id=run)


def produce_config_benchmarks(registry, run_id, config, *, acquire_source=None):
    """Post-publish CONFIG entry uses the identical saved producer and cache."""
    declaration = (config.get('data') or {}).get('tradable_benchmark')
    if declaration is None:
        return []
    from backtester.PerpetualBenchmark_backtester import validate_declaration
    validate_declaration(config)
    package = registry.result_packages.load_committed(run_id)
    candidates = sorted({a['candidate_id'] for a in package['artifacts']
        if a['artifact_type'] in ('perpetual_backtest_result.v1', 'cash_valuation_result.v1') and a.get('candidate_id')})
    if not candidates:
        raise ValueError('tradable_benchmark: no committed native primary candidate')
    options = {'acquire_source': acquire_source} if acquire_source is not None else {}
    return [produce_prepared(registry, prepare_saved_benchmark(registry, run_id, cid, declaration, **options)) for cid in candidates]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--run-id', required=True)
    parser.add_argument('--candidate-id', required=True)
    parser.add_argument('--source-run-id')
    parser.add_argument('--execute', action='store_true', help='Run only the benchmark; default is dry-run.')
    parser.add_argument('--declaration', default='{"kind":"buy_and_hold"}')
    args = parser.parse_args()
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(Path(__file__).resolve().parents[1])
    plan = prepare_saved_benchmark(registry, args.run_id, args.candidate_id, json.loads(args.declaration), args.source_run_id)
    output = produce_prepared(registry, plan) if args.execute else plan
    print(json.dumps(output, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
