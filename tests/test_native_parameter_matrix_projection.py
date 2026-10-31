from pathlib import Path

from app.api.payload_builders.parameter_matrix import _ParameterMatrixMixin


class NativeService(_ParameterMatrixMixin):
    def __init__(self, rows):
        self.rows = rows

    def _load_portfolio_matrix_summary(self, run_id):
        return Path('native-summary.json'), {'rows': self.rows, 'domain_count': 20,
            'selected_count': len(self.rows), 'executed_count': len(self.rows)}

    def _now_iso(self):
        return '2026-10-26T00:00:00Z'


def project(rows):
    return NativeService(rows)._build_portfolio_parameter_matrix_payload(
        run_id='saved', overview={'result_type': 'cash_spot'},
        overview_path=Path('overview.json'), ranking_config_override=None,
        acceptance_config_override=None)


def row(name, x, y, sharpe, sortino=None):
    return {'backtest_id': name, 'semantic_combo': {'x': x, 'y': y},
        'Sharpe': sharpe, 'Sortino': sortino, 'Calmar': 0.2,
        'Total_return': -0.1, 'candidate_detail_locator': {'candidate_id': name}}


def test_native_two_axis_projection_preserves_saved_metrics_null_identity_and_axes():
    rows = [row('a', 2, 10, .5, .7), row('b', 2, 20, None),
            row('c', 4, 10, 0), row('d', 4, 20, -.2)]
    payload = project(rows)
    assert payload['availability'] == 'available'
    assert payload['axis_values'] == {'x': [2, 4], 'y': [10, 20]}
    assert payload['default_x_axis'] != payload['default_y_axis']
    assert {'sortino', 'calmar'} <= set(payload['objectives'])
    indexed = {item['backtest_id']: item for item in payload['rows']}
    assert indexed['a']['sortino'] == .7 and indexed['b']['sortino'] is None
    assert indexed['c']['sharpe'] == 0 and indexed['a']['total_return'] == -.1
    assert indexed['d']['params'] == {'x': 4, 'y': 20}
    assert indexed['d']['candidate_detail_locator'] == rows[3]['candidate_detail_locator']
    assert payload['execution_counts']['executed_count'] == 4
    assert payload['study_summary']['best_robust_score'] is None


def test_observed_single_varied_axis_retains_table_and_fixed_axis_values():
    payload = project([row('a', 2, 10, .5), row('b', 4, 10, .2)])
    assert payload['availability'] == 'table_only_single_axis'
    assert payload['axis_values'] == {'x': [2, 4], 'y': [10]}
    assert payload['default_x_axis'] == 'x' and payload['default_y_axis'] == ''
    assert payload['aggregation_modes'] == ['ranked_table']


def test_native_sharpe_rank_is_positive_zero_negative_missing_with_deterministic_ties():
    payload = project([row('z', 2, 10, None), row('negative', 2, 20, -.2),
                       row('zero', 4, 10, 0), row('b', 4, 20, .5), row('a', 6, 20, .5)])
    assert [item['backtest_id'] for item in payload['rows']] == ['a', 'b', 'zero', 'negative', 'z']
    assert [item['rank'] for item in payload['rows']] == [1, 2, 3, 4, 5]
    assert payload['shortlist_rows'] == payload['rows']
    assert all('robust_score' not in item and 'local_plateau_score' not in item for item in payload['rows'])
