"""Lossless current-contract metric transport from verified committed metadata."""
import json
import math
import re

from app.runtime.artifact_coordination import registry_scope
from .composition_queries import CompositionQueries


METRIC_KEYS = {
    'metrics': '''total_return cagr annualized_std annualized_downside_risk max_drawdown
        average_drawdown recovery_factor sharpe sortino calmar periods_per_year elapsed_years
        var_95 var_99 cvar_95 cvar_99 skewness kurtosis max_drawdown_duration_days
        max_drawdown_duration_periods best_month worst_month positive_month_ratio bah_total_return
        bah_cagr bah_sharpe benchmark_correlation excess_return alpha beta average_long_exposure
        average_short_exposure average_cash_weight avg_holdings return_sample_count profitable_period_ratio
        downside_risk_mar_zero annualized_downside_risk_mar_zero sortino_mar_zero sharpe_effective_rf
        average_underwater_drawdown average_episode_drawdown scheduled_rebalances rebalance_count
        total_turnover avg_turnover avg_scheduled_turnover time_weighted_long_exposure
        time_weighted_short_exposure time_weighted_cash_weight time_weighted_gross_exposure
        time_weighted_net_exposure time_weighted_gross_holdings'''.split(),
    'cash_attribution': '''closed_net_pnl boundary_closed_net_pnl open_cycle_net_pnl gross_profit
        gross_loss win_rate average_profit average_loss profit_factor reconciled_net_pnl
        winning_closed_count losing_closed_count flat_closed_count average_net_pnl payoff_ratio
        source_trade_cost_total source_borrow_cost_total'''.split(),
    'trade_statistics': '''win_rate average_trade_return average_winning_trade_return
        average_losing_trade_return capital_weighted_profit_factor'''.split(),
}
IDS = frozenset(f'{namespace}.{key}' for namespace, keys in METRIC_KEYS.items() for key in keys)
DEFINITION_TEXT = {'formula_id', 'unit', 'basis', 'definition', 'cost_scope', 'sample_basis', 'producer'}
ROOT_FIELDS = set('''schema_version status run_id validation config identities weights_bps
    source_currencies aligned_period start_time_ms end_time_ms observation_count metrics
    metric_contract_version metric_definitions cumulative_sleeve_pnl total_rebalance_fees
    variance_contributions trade_statistics cash_attribution source_file_hashes artifacts'''.split())
BENCHMARK_CONTRACT_VERSION = 'composition_benchmark_comparison.v1'
BENCHMARK_METRIC_KEYS = frozenset('''total_return cagr excess_return sharpe_annualized beta alpha_period
    correlation tracking_error_period information_ratio_period information_ratio_annualized
    benchmark_passive.total_return.v1 benchmark_passive.cagr.v1 benchmark_passive.excess_return.v1
    benchmark_passive.sharpe_annualized.v1 benchmark_passive.beta.v1 benchmark_passive.alpha_period.v1
    benchmark_passive.correlation.v1 benchmark_passive.tracking_error_period.v1
    benchmark_passive.information_ratio_period.v1 benchmark_passive.information_ratio_annualized.v1
    benchmark_strategy.total_return.v1 benchmark_strategy.cagr.v1 benchmark_strategy.excess_return.v1
    benchmark_strategy.sharpe_annualized.v1 benchmark_strategy.beta.v1 benchmark_strategy.alpha_period.v1
    benchmark_strategy.correlation.v1 benchmark_strategy.tracking_error_period.v1
    benchmark_strategy.information_ratio_period.v1 benchmark_strategy.information_ratio_annualized.v1'''.split())
BENCHMARK_PUBLIC_FIELDS = {'selection', 'comparison', 'legacy_slot_applicability'}
BENCHMARK_PRIVATE_FIELDS = {'consumed_hashes', 'receipt', 'registry_control', 'test_flag'}
BENCHMARK_CONTEXT_FIELDS = {'availability_policy', 'calendar_id', 'label', 'provenance_kind', 'valuation_currency'}


class CompositionExportError(ValueError):
    def __init__(self, code='composition_export_invalid'):
        self.code = code
        super().__init__('已保存指標契約不完整或不受支援，無法匯出。')


def _require(condition):
    if not condition:
        raise CompositionExportError()


def _public_strings(value):
    """Reject absolute filesystem references instead of redacting metric meaning."""
    if isinstance(value, str):
        _require(not re.search(r'(?:[A-Za-z]:[\\/]|\\\\|file://|(?:^|\s)/(?:[^\s/]+/))', value))
    elif isinstance(value, dict):
        for key, item in value.items():
            _public_strings(key)
            _public_strings(item)
    elif isinstance(value, list):
        for item in value:
            _public_strings(item)


def _finite_metric(number):
    if type(number) not in (int, float):
        return False
    try:
        return math.isfinite(number)
    except OverflowError:
        return False


def _path_free_text(value, *, max_length=512):
    _require(isinstance(value, str) and bool(value) and len(value) <= max_length)
    _require('/' not in value and '\\' not in value)
    return value


def _public_benchmark_selection(value):
    _require(isinstance(value, dict))
    kind = value.get('kind')
    if kind == 'saved_strategy_nav':
        _require(set(value) == {'kind', 'identity'})
        identity = value['identity']
        _require(isinstance(identity, dict) and set(identity) == {
            'run_id', 'candidate_id', 'result_hash', 'parameter_hash', 'data_version'
        })
        for key in ('run_id', 'candidate_id'):
            _path_free_text(identity[key])
        for key in ('result_hash', 'parameter_hash'):
            _require(isinstance(identity[key], str)
                     and re.fullmatch(r'(?:sha256:)?[0-9a-f]{64}', identity[key]))
        _require(isinstance(identity['data_version'], str)
                 and re.fullmatch(r'mdbv3-sha256-[0-9a-f]{64}', identity['data_version']))
    elif kind == 'passive_total_return_price':
        _require(set(value) == {'kind', 'benchmark_id', 'attestation_content_hash'})
        _path_free_text(value['benchmark_id'])
        _require(re.fullmatch(r'sha256:[0-9a-f]{64}', value['attestation_content_hash']))
    else:
        raise CompositionExportError('composition_export_unsupported')
    _public_strings(value)
    return value


def _public_benchmark_metric(value):
    _require(isinstance(value, dict) and set(value) == {'value', 'unavailable_reason'})
    number, reason = value['value'], value['unavailable_reason']
    _require((number is None and isinstance(reason, str) and bool(reason)) or (
        _finite_metric(number) and reason is None))
    _public_strings(value)
    return value


def _public_benchmark_definition(value):
    allowed = DEFINITION_TEXT | {'sample_count', 'source_roles'}
    _require(isinstance(value, dict) and set(value) <= allowed and 'unit' in value)
    _require(all(isinstance(value[key], str) and value[key] for key in set(value) & DEFINITION_TEXT))
    if 'sample_count' in value:
        _require(type(value['sample_count']) is int and value['sample_count'] >= 0)
    if 'source_roles' in value:
        _require(isinstance(value['source_roles'], list)
                 and all(isinstance(role, str) and role and '/' not in role and '\\' not in role
                         for role in value['source_roles']))
    _public_strings(value)
    return value


def _public_benchmark_comparison(value):
    fields = {
        'schema_version', 'namespace', 'precision_policy', 'n_portfolio_intervals',
        'n_paired_intervals', 'n_dropped_intervals', 'paired_contiguous',
        'complete_window_coverage', 'paired_elapsed_ms', 'metrics',
        'metric_definitions', 'sample_counts',
    }
    required = fields - {'namespace', 'precision_policy'}
    _require(isinstance(value, dict) and set(value) <= fields and required <= set(value))
    _require(value['schema_version'] == BENCHMARK_CONTRACT_VERSION)
    if 'namespace' in value:
        _require(value['namespace'] in {'benchmark_passive', 'benchmark_strategy'})
    if 'precision_policy' in value:
        _require(isinstance(value['precision_policy'], str) and bool(value['precision_policy']))
    for key in ('n_portfolio_intervals', 'n_paired_intervals', 'n_dropped_intervals', 'paired_elapsed_ms'):
        _require(type(value[key]) is int and value[key] >= 0)
    _require(type(value['paired_contiguous']) is bool)
    _require(type(value['complete_window_coverage']) is bool)
    for field in ('metrics', 'metric_definitions', 'sample_counts'):
        _require(isinstance(value[field], dict) and bool(value[field])
                 and set(value[field]) <= BENCHMARK_METRIC_KEYS)
    metric_keys = set(value['metrics'])
    _require(metric_keys == set(value['metric_definitions']) == set(value['sample_counts']))
    for key in metric_keys:
        _public_benchmark_metric(value['metrics'][key])
        _public_benchmark_definition(value['metric_definitions'][key])
        _require(type(value['sample_counts'][key]) is int and value['sample_counts'][key] >= 0)
    _public_strings(value)
    return value


def _public_legacy_slot_applicability(value):
    _require(isinstance(value, dict))
    for slot, item in value.items():
        _require(isinstance(slot, str) and re.fullmatch(r'metrics\.[A-Za-z0-9_]+', slot))
        _require(isinstance(item, dict))
        keys = set(item)
        if keys == {'applicable', 'versioned_metric'}:
            _require(type(item['applicable']) is bool)
            _require(isinstance(item['versioned_metric'], str)
                     and re.fullmatch(r'benchmark_(?:passive|strategy)\.[A-Za-z0-9_]+\.v[0-9]+', item['versioned_metric']))
        elif keys == {'applicability', 'value_path', 'formula_id'}:
            _require(item['applicability'] in {
                'benchmark_value_in_versioned_namespace', 'strategy_comparator_not_passive'
            })
            for key in ('value_path', 'formula_id'):
                _require(item[key] is None or (
                    isinstance(item[key], str)
                    and re.fullmatch(r'benchmark\.(?:comparison\.)?metrics\.[A-Za-z0-9_]+', item[key])
                    or isinstance(item[key], str)
                    and re.fullmatch(r'benchmark_(?:passive|strategy)\.[A-Za-z0-9_]+\.v[0-9]+', item[key])
                ))
        else:
            raise CompositionExportError('composition_export_unsupported')
    _public_strings(value)
    return value


def _public_benchmark(value):
    _require(isinstance(value, dict)
             and set(value) <= BENCHMARK_PUBLIC_FIELDS | BENCHMARK_PRIVATE_FIELDS | BENCHMARK_CONTEXT_FIELDS
             and BENCHMARK_PUBLIC_FIELDS <= set(value))
    _require(all(isinstance(value[key], str) and value[key] for key in set(value) & BENCHMARK_CONTEXT_FIELDS))
    return {
        'selection': _public_benchmark_selection(value['selection']),
        'comparison': _public_benchmark_comparison(value['comparison']),
        'legacy_slot_applicability': _public_legacy_slot_applicability(value['legacy_slot_applicability']),
    }


def composition_metric_export(registry, run_id, *, ai_readable=False):
    views = CompositionQueries(registry)
    # Bind the public content hash to the same committed descriptor and bytes.
    # Package scope excludes publication between manifest validation and lookup.
    with registry_scope(registry, run_id, 'package'):
        manifest = views.manifest(run_id)
        record, _ = views.packages.require_candidate_artifact(
            run_id, 'composition', {'composition_analysis_manifest' if manifest['schema_version'] == 'strategy_composition_analysis_bundle.v2' else 'composition_manifest'}
        )
        verified = views.sources._json(run_id, record)
        _require(verified == manifest)
        manifest_content_hash = record['content_hash']
    schema = manifest['schema_version']
    legacy = schema == 'strategy_composition_bundle.v1'
    analysis = schema == 'strategy_composition_analysis_bundle.v2'
    v2_fields = set("""analysis_cash_attribution analysis_trade_statistics analysis_metric_namespaces
        boundary_trade_policy calculation consumed_parent_roles correlations effective_window
        excluded_first_row_rebalance_fee execution_mode initial_allocation_fee_policy interval_boundary
        monthly_returns normalization parent parent_manifest parent_package requested_window
        return_interval_count rolling_correlations yearly_returns period_ledger_contract
        benchmark_contract_version benchmark""".split())
    if (schema not in {'strategy_composition_bundle.v1', 'strategy_composition_bundle.v2', 'strategy_composition_analysis_bundle.v2'}
            or manifest.get('metric_contract_version') != ('composition_metrics.v2' if legacy else 'composition_metrics.v2+analysis_mar.v1')
            or set(manifest) - (ROOT_FIELDS if legacy else ROOT_FIELDS | v2_fields)):
        raise CompositionExportError('composition_export_unsupported')
    if not analysis and (not isinstance(manifest.get('config'), dict) or manifest['config'].get('schema_version') != 'strategy_composition.v1'):
        raise CompositionExportError('composition_export_unsupported')
    metric_keys = METRIC_KEYS if legacy else {
        'metrics': [*METRIC_KEYS['metrics'], 'downside_risk_mar_configured', 'annualized_downside_risk_mar_configured', 'sortino_mar_configured'],
        'analysis_cash_attribution': METRIC_KEYS['cash_attribution'],
        'analysis_trade_statistics': METRIC_KEYS['trade_statistics'],
    }
    if not legacy:
        _require(not {'cash_attribution', 'trade_statistics'} & set(manifest))
        _require(manifest.get('boundary_trade_policy') == 'entry_time_strictly_after_first_effective_row.v1')
        _require(manifest.get('execution_mode') == ('analyze_saved' if analysis else 'reconfigure_new'))
        _require(isinstance(manifest.get('calculation'), dict) and manifest['calculation'].get('schema_version') == 'strategy_composition_analysis.v2')
        for window in ('requested_window', 'effective_window'):
            _require(isinstance(manifest.get(window), dict) and set(manifest[window]) == {'start_time_ms', 'end_time_ms'})
            _require(all(type(value) is int for value in manifest[window].values())
                     and manifest[window]['start_time_ms'] <= manifest[window]['end_time_ms'])
    definitions = manifest.get('metric_definitions')
    # Earlier v2 producers predate the paired funding and dividend fields.
    cash_namespace = 'cash_attribution' if legacy else 'analysis_cash_attribution'
    cash_section = manifest.get(cash_namespace)
    additions = ('source_funding_pnl_total', 'account_dividend_net_income_total')
    if isinstance(cash_section, dict) and any(key in cash_section for key in additions):
        metric_keys = {**metric_keys, cash_namespace: [*metric_keys[cash_namespace], *additions]}
    expected_ids = {f'{namespace}.{key}' for namespace, keys in metric_keys.items() for key in keys}
    _require(isinstance(definitions, dict) and set(definitions) == expected_ids)
    values = {}
    for namespace, keys in metric_keys.items():
        section = manifest.get(namespace)
        _require(isinstance(section, dict))
        # Extra scalar counters are context, but any new metric requires an adapter.
        present = {key for key, value in section.items() if isinstance(value, dict)}
        _require(present == set(keys))
        for key in keys:
            identity = f'{namespace}.{key}'
            value = section[key]
            _require(set(value) == {'value', 'unavailable_reason'})
            number, reason = value['value'], value['unavailable_reason']
            _require((number is None and isinstance(reason, str) and bool(reason)) or (
                _finite_metric(number) and reason is None))
            definition = definitions[identity]
            _require(isinstance(definition, dict) and set(definition) == DEFINITION_TEXT | {'sample_count', 'source_roles'})
            _require(all(isinstance(definition[k], str) and definition[k] for k in DEFINITION_TEXT))
            _require(type(definition['sample_count']) is int and definition['sample_count'] >= 0)
            _require(isinstance(definition['source_roles'], list)
                     and all(isinstance(role, str) and role for role in definition['source_roles']))
            values[identity] = value
    if not analysis:
        for field in ('start_time_ms', 'end_time_ms', 'observation_count'):
            _require(type(manifest.get(field)) is int)
        _require(manifest['start_time_ms'] <= manifest['end_time_ms'] and manifest['observation_count'] > 0)
        _require(isinstance(manifest.get('identities'), list) and bool(manifest['identities']))
        identity_keys = {'run_id', 'candidate_id', 'result_hash', 'parameter_hash', 'data_version'}
        _require(all(isinstance(identity, dict) and set(identity) == identity_keys
                     and all(isinstance(value, str) and value for value in identity.values())
                     for identity in manifest['identities']))
    benchmark = None
    if not legacy and ('benchmark' in manifest or 'benchmark_contract_version' in manifest):
        _require(manifest.get('benchmark_contract_version') == BENCHMARK_CONTRACT_VERSION)
        benchmark = _public_benchmark(manifest.get('benchmark'))
    output = {
        'schema_version': 'composition_metric_export.v1',
        'surface': 'ai-readable' if ai_readable else 'export',
        'run_id': manifest['run_id'],
        'source_schema_version': manifest['schema_version'],
        'manifest_content_hash': manifest_content_hash,
        'metric_contract_version': manifest['metric_contract_version'],
        **({key: manifest[key] for key in ('parent', 'normalization', 'return_interval_count')} if analysis else {
            'identities': manifest['identities'], 'config': manifest['config'],
            'weights_bps': manifest['weights_bps'], 'source_currencies': manifest['source_currencies'],
        }),
        'effective_window': manifest['effective_window'] if not legacy else {key: manifest[key] for key in (
            'start_time_ms', 'end_time_ms', 'observation_count', 'aligned_period')},
        'metric_values': values,
        'metric_definitions': definitions,
        'interpretation': {
            'authority': 'verified_committed_composition_manifest',
            'nulls': 'Unavailable values retain their saved reasons; never zero-filled.',
            'scope': 'Local structured research data; no external AI request or financial recalculation.',
        },
    }
    if not legacy:
        output.update({key: manifest[key] for key in (
            'execution_mode', 'requested_window', 'calculation', 'boundary_trade_policy',
            'initial_allocation_fee_policy')})
        for key in ('interval_boundary', 'analysis_metric_namespaces', 'excluded_first_row_rebalance_fee',
                    'period_ledger_contract', 'aligned_period', 'observation_count'):
            if key in manifest:
                output[key] = manifest[key]
        if benchmark is not None:
            output['benchmark_contract_version'] = BENCHMARK_CONTRACT_VERSION
            output['benchmark'] = benchmark
    _public_strings(output)
    _require(len(json.dumps(output, allow_nan=False).encode('utf-8')) <= 256 * 1024)
    return output
