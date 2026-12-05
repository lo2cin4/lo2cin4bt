"""Explicit initial holdings: control-plane derivation, never financial computation."""
import copy
import logging
import math
from datetime import date, timedelta

STRATEGY_FILL_FIELDS = (
    "entry_price", "entry_time", "exit_price", "exit_time", "session_scope",
    "same_session_exit", "hold_bars", "reset_timer", "timer",
)

class MissingBenchmarkExecutionSource(ValueError):
    """The registry has no candidate source for the declared provider and symbols."""


def validate_policy(declaration, *, cash):
    expected = (
        'first_session_close.v1', 'first_eligible_close.v1', 'first_eligible_open.v1',
    ) if cash else ('first_eligible_open.v1',)
    if (declaration.get('kind') != 'buy_and_hold'
            or set(declaration) != {'kind', 'weights', 'execution_policy'}
            or declaration['execution_policy'] not in expected):
        raise ValueError('initial benchmark: explicit supported holding policy required')
    weights = declaration['weights']
    if (not isinstance(weights, dict) or not weights
            or any(isinstance(v, bool) or not isinstance(v, (int, float))
                   or not math.isfinite(v) or v < 0 for v in weights.values())
            or abs(sum(weights.values()) - 1) > 1e-12):
        raise ValueError('initial benchmark: fully invested nonnegative weights required')


def derive_hold_config(config, declaration, *, initial_offset=0):
    cash = 'cash_quantity_capability' in config['simulation']
    validate_policy(declaration, cash=cash)
    result = copy.deepcopy(config)
    symbols = result['universe']['symbols']
    if set(declaration['weights']) - set(symbols):
        raise ValueError('initial benchmark: target absent from selected source universe')
    weights = {symbol: declaration['weights'].get(symbol, 0) for symbol in symbols}
    for field in ('selection', 'ranking', 'filters', 'filter', 'overlay', 'legs', 'events'):
        result.pop(field, None)
    result['computed_fields'], result['signals'], result['parameter_domains'] = [], {}, {}
    result['platform'].update(strategy_profile_id='allocation_portfolio' if cash else 'calendar_event_portfolio',
                              strategy_mode_id='multi_asset_portfolio', workflow_id='single_backtest')
    result['platform'].pop('strategy_preset_id', None)
    result.pop('strategy_preset_id', None)
    result.get('combo_limits', {}).pop('execution_selection', None)
    result['data'].pop('tradable_benchmark', None)
    result['rebalance'] = {'trigger': {'op': 'calendar.first_session'}}
    result['allocation'] = dict(method='fixed_weights', weights=weights, cash_policy='keep_unallocated_cash')
    result['risk'].update(allow_short=False, long_short='long_only')
    result['risk'].pop('target_net_exposure', None)
    result['risk'].pop('requires_previous_source_session_proof', None)
    fill = result['fill_model']
    for key in STRATEGY_FILL_FIELDS:
        fill.pop(key, None)
    phase = 'open' if declaration['execution_policy'] == 'first_eligible_open.v1' else 'close'
    if cash:
        cap = result['simulation']['cash_quantity_capability']
        cap['execution_timing'] = dict(mode='scheduled_bar_proxy', reference_policy='previous_completed_close',
            rebalance_ordering='reduce_then_short_then_long' if cap['schema_version']=='cash_quantity_execution.v5' else 'sell_then_canonical_buy')
        cap['raw_price_source']['execution_price_field'] = 'close'
    fill['timing'] = 'timeline'
    action = dict(signal='rebalance', action='set_target_weights', offset_bars=initial_offset,
                  price=phase)
    if not cash:
        action['weights'] = weights
    fill['actions'] = [action]
    fill['position_policy'] = {'on_entry_signal_while_holding': 'ignore_new_signal'}
    return result


def author_missing_benchmark_source(config, declaration, primary, verify_instrument):
    """Derive a same-provider stock source from a declared comparison instrument."""
    validate_policy(declaration, cash=True)
    data = config['data']
    benchmark = data.get('benchmark') or {}
    provider = primary['data_requirements']['provider_config']['provider']
    weights = declaration['weights']
    symbol = benchmark.get('symbol')
    if (not symbol or weights != {symbol: 1} or data.get('provider') != provider
            or benchmark.get('provider') != provider):
        raise ValueError('initial benchmark: source requires an explicit same-provider comparison instrument')
    capability = config['simulation']['cash_quantity_capability']
    quote_currency = capability['fee_model']['fee_currency']
    verify_instrument(provider, symbol, quote_currency)
    source = copy.deepcopy(config)
    source['universe'] = {'symbols': [symbol], 'universe_policy': 'all_symbols'}
    source['simulation']['instrument_terms'] = [{
        'symbol': symbol, 'instrument_id': symbol, 'settlement_currency': quote_currency,
        'corporate_action_status': 'stock_basis_action_evidence',
    }]
    source_capability = source['simulation']['cash_quantity_capability']
    source_capability.pop('instrument_policies', None)
    stock_policy = source_capability.get('stock_price_basis_policy') or {}
    if stock_policy.get('schema_version') in ('stock_price_basis_policy.v2', 'stock_price_basis_policy.v3'):
        # WFA children carry bindings for the primary symbols. A different
        # instrument must obtain its own evidence under the same source policy.
        fields = ('provider_quote_basis', 'decision_basis', 'execution_transform')
        restore = stock_policy['schema_version'] == 'stock_price_basis_policy.v3'
        if restore:
            fields += ('source_unit_policy', 'derived_price_normalization')
        source_capability['stock_price_basis_policy'] = {
            **{key: stock_policy[key] for key in fields},
            'schema_version': 'stock_price_basis_authoring.v2' if restore else 'stock_price_basis_authoring.v1',
            'basis_asof_policy': 'retrieval_time',
        }
    source['data'].pop('benchmark', None)
    source['data'].pop('evaluation_window', None)
    score_window = primary.get('workflow', {}).get('window')
    if score_window is not None:
        # The score window includes its last session. Provider retrieval
        # excludes its end date, even when that date is a trading session.
        exclusive_end = date.fromisoformat(score_window['end'][:10]) + timedelta(days=1)
        source['data']['end_date'] = max(source['data']['end_date'], exclusive_end.isoformat())
    source['risk']['max_positions'] = 1
    source['metadata']['strategy_id'] = f'benchmark_source_{symbol.casefold()}'
    source['platform'].update(display_label=f'{symbol} | Buy and hold benchmark | {provider}', is_default=False)
    return derive_hold_config(source, declaration, initial_offset=1)


def comparison_terms(request):
    """Exclude exactly strategy scheduling and instrument/source identity, retain economics.

    Price-basis policy and symbol-specific policies are verified by each native
    account against its own sealed bundle; their source cache hashes are not fees.
    Unknown economic keys remain in the projection and therefore fail equality.
    """
    sim = copy.deepcopy(request['simulation'])
    fill = sim.pop('fill_model')
    for key in ('actions', 'timing', 'position_policy', 'baseline_weights', 'price', 'execution_model') + STRATEGY_FILL_FIELDS:
        fill.pop(key, None)
    sim['fill_execution_terms'] = fill
    sim.pop('instrument_terms', None)
    risk = sim['risk']
    for key in ('allow_short', 'long_short', 'target_net_exposure', 'max_positions',
                'requires_previous_source_session_proof'):
        risk.pop(key, None)
    cap = sim.get('cash_quantity_capability')
    if cap is not None:
        cap.pop('stock_price_basis_policy', None)
        policies = cap.pop('instrument_policies', {})
        # Source-specific instrument policies must carry the same corporate policy.
        for policy in policies.values():
            if set(policy) - {'stock_price_basis_policy', 'corporate_actions'}:
                raise ValueError('initial benchmark: unknown instrument economic policy')
            if corporate_terms(policy.get('corporate_actions')) != corporate_terms(cap.get('corporate_actions')):
                raise ValueError('initial benchmark: heterogeneous corporate action policy')
        if 'corporate_actions' in cap:
            cap['corporate_actions'] = corporate_terms(cap['corporate_actions'])
        cap.pop('execution_timing', None)
        # Exact source identities and scheduling are verified per sealed account.
        # Keep provider, raw basis, currency, precision and unknown financial keys.
        cap.get('raw_price_source', {}).pop('source_identity', None)
        cap.get('raw_price_source', {}).pop('execution_price_field', None)
        for key in ('source_identity', 'instrument'):
            cap.get('settlement_currency_source', {}).pop(key, None)
    else:
        identity = sim['perpetual_execution_spec']['account']['identity']
        for key in ('candidate_id', 'execution_id', 'strategy_id', 'instrument'):
            identity.pop(key, None)
    return sim


def cash_source_grid_matches(rows, symbols, capability):
    """Require the source's sealed cash grid to match the new account terms."""
    fields = ("price_scale", "price_increment", "quantity_scale", "quantity_increment",
              "money_scale", "money_increment")
    seen = set()
    for row in rows:
        if row["symbol"] not in symbols:
            continue
        seen.add(row["symbol"])
        if any(row[field] != capability.get(field) for field in fields):
            return False
    return seen == symbols


def resolve_source(registry, run_id, primary, declaration, manifest_path, source_run_id=None):
    """Bounded committed-source lookup, shared by normal and saved CONFIG entry."""
    import json
    from pathlib import Path
    from dataloader.market_data_bundle import MarketDataBundleV3, validate_market_data_bundle_v3_replay
    from runtime_transport.engine_service_client import EngineServiceError
    from runtime_contracts.windows_path_io import read_text, io_path
    import pyarrow.parquet as pq
    targets = {s for s, w in declaration['weights'].items() if w > 0}
    provider = primary['data_requirements']['provider_config']['provider']
    candidates = [run_id]
    if source_run_id and source_run_id != run_id:
        candidates.append(source_run_id)
    if not source_run_id:
        candidates += [r['run_id'] for r in registry.list_benchmark_source_runs(provider=provider, symbols=targets)
                       if r.get('run_id') != run_id]
    failures = []
    for candidate in candidates:
        try:
            store = registry.result_packages
            snapshot = registry.resolve_run_paths(candidate)['snapshot_dir']
            config_path = snapshot/'run_config.json'
            if not source_run_id or (candidate == run_id and candidate != source_run_id):
                # Only rule out a definite mismatch; a possible source still
                # takes the original committed-package and identity checks.
                try:
                    peek = json.loads(read_text(config_path, encoding='utf-8-sig'))
                    data = peek.get('data') if isinstance(peek, dict) else None
                    universe = peek.get('universe') if isinstance(peek, dict) else None
                    candidate_provider = data.get('provider') if isinstance(data, dict) else None
                    candidate_symbols = universe.get('symbols') if isinstance(universe, dict) else None
                    if (isinstance(candidate_provider, str) and candidate_provider
                            and isinstance(candidate_symbols, list)
                            and all(isinstance(value, str) for value in candidate_symbols)
                            and (candidate_provider != provider or not targets.issubset(candidate_symbols))):
                        continue
                except (OSError, ValueError, TypeError):
                    pass  # Preserve the original path for missing/invalid data.
            package = store.load_committed(candidate)
            config = json.loads(read_text(config_path, encoding='utf-8-sig'))
            if config['data']['provider'] != provider or not targets.issubset(config['universe']['symbols']):
                continue
            if candidate == run_id:
                path = Path(manifest_path)
                request = primary
            else:
                native_records = [a for a in package['artifacts'] if a['artifact_type'] == 'cash_valuation_result.v1']
                if not native_records:
                    raise ValueError('committed cash valuation evidence is absent')
                native_path = registry.app_paths['root']/native_records[0]['relative_path']
                store.verify_artifact_path(candidate, native_path)
                native = json.loads(read_text(native_path, encoding='utf-8'))
                path = snapshot/'market_data_bundle'/native['source_bundle_id']/'manifest.json'
                bound = snapshot/'bound_engine_request.json'
                # This file is a source context, not an assertion of primary request identity.
                request = json.loads(read_text(bound, encoding='utf-8'))
            bundle = MarketDataBundleV3.open(io_path(path))
            manifest = bundle.read_manifest()
            if candidate != run_id:
                validate_market_data_bundle_v3_replay(manifest, path.parent)
                if native['source_bundle_id']!=manifest['bundle_id'] or native['source_content_hash']!=manifest['seal']['content_hash']:
                    raise ValueError('selected source native seal differs')
                from backtester.EngineRequest_backtester import validate_engine_request
                from backtester.EvaluationInterval_backtester import resolve_evaluation_interval, apply_evaluation_interval
                if request['request_hash']!=native['request_hash']:
                    interval=resolve_evaluation_interval(engine_request=request,manifest=manifest,execution_session_labels=bundle.load_execution_timeline()['session_label'].tolist())
                    request=apply_evaluation_interval(request,interval)
                validate_engine_request(request)
                if request['request_hash']!=native['request_hash']:
                    raise ValueError('selected source context request differs from committed native request')
            if not targets.issubset(manifest['execution_stream']['symbols']):
                continue
            if 'cash_quantity_capability' in primary['simulation']:
                evidence = manifest['tables']['cash_execution_evidence']
                columns = ['symbol', 'session_label', 'price_scale', 'price_increment',
                           'quantity_scale', 'quantity_increment', 'money_scale', 'money_increment']
                evidence_rows = pq.read_table(io_path(path.parent/evidence['path']), columns=columns)
                if not cash_source_grid_matches(evidence_rows.to_pylist(), set(manifest['execution_stream']['symbols']),
                                                primary['simulation']['cash_quantity_capability']):
                    raise ValueError('execution source cash precision or quantity grid differs from primary account')
                table = evidence_rows.select(['symbol', 'session_label']).to_pandas()
                window = primary['workflow']['window']
                if primary['simulation']['cash_quantity_capability'].get('corporate_actions'):
                    if 'stock_basis_action_evidence' not in manifest['tables']:
                        raise ValueError('stock corporate-action evidence absent')
                covered = True
                for symbol in targets:
                    labels = table.loc[table.symbol == symbol, 'session_label']
                    if labels.empty or labels.min() > window['start'][:10] or labels.max() < window['end'][:10]:
                        covered = False
                        break
                if not covered:
                    if candidate == source_run_id or candidate == run_id:
                        raise ValueError('execution source does not cover formal score window')
                    # A verified source for another window is not eligible.
                    continue
            return dict(run_id=candidate, config=config, request=request, manifest=manifest, manifest_path=str(path))
        except (ValueError, KeyError, FileNotFoundError, EngineServiceError) as exc:
            if isinstance(exc, EngineServiceError) and (exc.retryable or exc.code != "operation_failed"):
                raise
            if candidate == source_run_id:
                raise ValueError('initial benchmark explicit source invalid: '+str(exc)) from exc
            if candidate == run_id and not isinstance(exc, FileNotFoundError):
                raise
            failures.append(f'{candidate}: {exc}')
            if candidate != run_id:
                logging.getLogger(__name__).info(
                    "Ignoring incompatible benchmark cache candidate %s: %s", candidate, exc
                )
    error = ValueError if source_run_id else MissingBenchmarkExecutionSource
    raise error('initial benchmark: no committed same-provider source for '+','.join(sorted(targets))+'; '+ '; '.join(failures[-3:]))


def _initial_execution_identity(*, request, declaration, manifest, window, engine_hash):
    execution_identity = dict(
        declaration=declaration, source_bundle_id=manifest['bundle_id'],
        source_content_hash=manifest['seal']['content_hash'], window=window,
        simulation=request['simulation'], data_requirements=request['data_requirements'],
        source_config_hash=request['lineage']['source_config_hash'], engine_sha256=engine_hash,
    )
    spec = execution_identity['simulation'].get('perpetual_execution_spec')
    if spec:
        spec = copy.deepcopy(spec)
        for key in ('candidate_id', 'execution_id', 'strategy_id'):
            spec['account']['identity'].pop(key, None)
        execution_identity['simulation'] = dict(request['simulation'], perpetual_execution_spec=spec)
    return execution_identity


def prepare_initial(registry, run_id, candidate_id, declaration, primary, native, native_path,
                    report, manifest_path, immutable, performance_path=None, source_run_id=None, *,
                    verified_wfa_context=None, acquire_source=None):
    from backtester.SavedBenchmark_backtester import digest, identity_hash, relation_run_id, financial_terms
    from backtester.EngineRequest_backtester import build_engine_request, engine_request_hash, validate_engine_request
    from backtester.ExecutionCapabilityPreflight_backtester import preflight_execution_capability
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_BIN
    import copy
    try:
        source = resolve_source(registry, run_id, primary, declaration, manifest_path, source_run_id)
    except MissingBenchmarkExecutionSource:
        if acquire_source is None:
            raise
        acquired = acquire_source(registry_config(registry, run_id), declaration, primary)
        source = resolve_source(registry, run_id, primary, declaration, manifest_path, acquired)
    window = primary['workflow']['window']
    cash = 'cash_quantity_capability' in primary['simulation']
    base = copy.deepcopy(source['config'])
    # Retain the primary account's financial settings; only source-bound evidence
    # and instrument identities come from the selected source account.
    base['simulation'] = copy.deepcopy(registry_config(registry, run_id)['simulation'])
    if cash:
        cap = copy.deepcopy(primary['simulation']['cash_quantity_capability'])
        source_cap = source['request']['simulation']['cash_quantity_capability']
        for key in ('stock_price_basis_policy', 'instrument_policies', 'raw_price_source', 'settlement_currency_source'):
            if key in source_cap:
                cap[key] = copy.deepcopy(source_cap[key])
            else:
                cap.pop(key, None)
        base['simulation']['cash_quantity_capability'] = cap
        base['simulation']['instrument_terms'] = copy.deepcopy(source['request']['simulation']['instrument_terms'])
    base['fill_model'] = copy.deepcopy(registry_config(registry, run_id)['fill_model'])
    base['risk'] = copy.deepcopy(primary['simulation']['risk'])
    initial_offset = 0
    if cash and declaration['execution_policy'] in ('first_eligible_close.v1', 'first_eligible_open.v1'):
        from dataloader.market_data_bundle import MarketDataBundleV3
        from runtime_contracts.windows_path_io import io_path
        labels=MarketDataBundleV3.open(io_path(source['manifest_path'])).load_execution_timeline()['session_label'].tolist()
        initial_offset = int(not any(label < window['start'][:10] for label in labels))
    config = derive_hold_config(base, declaration, initial_offset=initial_offset)
    config['data']['evaluation_policy'] = dict(contract_version='evaluation-policy.v1', start_mode='prehistory' if window['history_start'] < window['start'] else 'cold_start')
    config['data']['evaluation_window'] = dict(history_start=window['history_start'], score_start=window['start'], score_end=window['end'])
    for field in ('start_date', 'end_date'):
        config['data'][field] = config['data'][field].split('T')[0]
    config['data']['start_date'] = min(config['data']['start_date'], window['history_start'][:10])
    if cash and verified_wfa_context is not None and source['run_id'] == run_id:
        from backtester.SavedBenchmark_backtester import _restore_cash_acquisition_bounds
        _restore_cash_acquisition_bounds(config, verified_wfa_context, window)
    config['metadata']['strategy_id'] = 'benchmark_initial_hold'
    request = build_engine_request(config, request_id='benchmark_initial_hold', run_scope='single', window=window)
    request['data_requirements'] = copy.deepcopy(source['request']['data_requirements'])
    request['strategy']['stream_binding'] = copy.deepcopy(source['request']['strategy']['stream_binding'])
    # Data acquisition dates remain source context; formal workflow owns scoring.
    terms = comparison_terms(primary)
    actual_terms = comparison_terms(request)
    if actual_terms != terms:
        raise ValueError('initial benchmark: comparison economics differ: '+','.join(k for k in terms if terms[k] != actual_terms.get(k)))
    manifest = source['manifest']
    engine_hash = digest(_ENGINE_SERVICE_BIN)
    # This request uses the fixed provisional ID, avoiding a signature cycle.
    execution_identity = _initial_execution_identity(
        request=request, declaration=declaration, manifest=manifest,
        window=window, engine_hash=engine_hash,
    )
    signature = identity_hash(execution_identity)
    config['metadata']['strategy_id'] = 'benchmark_hold_'+signature[:24]
    request = build_engine_request(config, request_id='benchmark_hold_'+signature[:24], run_scope='single', window=window)
    request['data_requirements'] = copy.deepcopy(source['request']['data_requirements'])
    request['strategy']['stream_binding'] = copy.deepcopy(source['request']['strategy']['stream_binding'])
    request['request_hash'] = engine_request_hash(request)
    validate_engine_request(request)
    preflight = preflight_execution_capability(request, candidate_count=1, requested_materialization='full')
    source_contract = dict(schema_version='independently_sealed_accounts.v1',
        primary=dict(source_bundle_id=native['source_bundle_id'],source_content_hash=native['source_content_hash']),
        benchmark=dict(source_bundle_id=manifest['bundle_id'],source_content_hash=manifest['seal']['content_hash']))
    baseline = 'benchmark_'+signature
    binding = dict(run_id=run_id, candidate_id=candidate_id,request_hash=primary['request_hash'],result_hash=report['result_hash'],native_result_path=str(native_path),native_file_sha256=digest(native_path))
    result = dict(schema_version='saved_benchmark_plan.v1', declaration=declaration, signature=signature, baseline_run_id=baseline,
        relation_run_id=relation_run_id(run_id,candidate_id,report['result_hash']),primary=binding,
        source_bundle_id=manifest['bundle_id'],source_content_hash=manifest['seal']['content_hash'],source_run_id=source['run_id'],
        source_contract=source_contract, manifest_path=source['manifest_path'],manifest_sha256=digest(source['manifest_path']), window=window,
        terms=financial_terms(request),comparison_terms=terms,engine_sha256=engine_hash,request=request,primary_request=primary,config=config,
        immutable_primary_files=immutable,output_root=str(registry.app_paths['root']/'run_snapshots'/baseline/'managed_artifacts'/'benchmark_accounts'),
        expected_execute_candidate_ids=[request['strategy']['strategy_id']],primary_execute=False,preflight=preflight.to_dict())
    if cash:
        result.update(account_kind='cash',primary_performance_path=str(performance_path))
    return result


def registry_config(registry, run_id):
    import json
    from runtime_contracts.windows_path_io import read_text
    return json.loads(read_text(registry.resolve_run_paths(run_id)['snapshot_dir']/'run_config.json', encoding='utf-8-sig'))


def corporate_terms(policy):
    result = copy.deepcopy(policy)
    if result:
        for action in ('dividends','splits'):
            if result.get(action,{}).get('mode') in ('verified_none','source_required'):
                result[action]['mode'] = 'same_provider_verified_actions'
    return result
