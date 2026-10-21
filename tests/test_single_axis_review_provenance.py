from pathlib import Path

import pytest

from app.api.payload_builders.parameter_matrix import _ParameterMatrixMixin


@pytest.mark.parametrize('result_type', ['portfolio', 'usdt_perpetual'])
def test_fixed_single_axis_results_are_declared_as_post_run_review(result_type):
    class Service(_ParameterMatrixMixin):
        def _now_iso(self):
            return '2026-10-04T00:00:00Z'

    rows = [{'backtest_id': 'strategy:parameter_matrix:n_20',
             'semantic_combo': {'n': 20}, 'sharpe': 0.5}]
    payload = Service()._build_table_only_parameter_matrix_payload(
        run_id='saved-run', rows=rows, param_axes=['n'],
        overview_path=Path('metrics.json'), result_type=result_type,
        artifact_type='metrics')
    assert 'study_summary_derived_from_existing_results' in payload['study_summary']['warnings']
    assert payload['study_summary']['sampler'] == 'post_run_review'
    assert payload['ml_search_status'] == 'not_applicable'
    assert payload['rows'] == payload['shortlist_rows'] == rows
