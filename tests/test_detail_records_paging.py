from types import SimpleNamespace

import pytest

from app.api.service import AppAPIService
from app.api.static_result_projections import project_candidate_artifact_detail


@pytest.mark.parametrize("section", ["trade_rows", "closed_trade_rows", "monthly_return_rows"])
def test_derived_section_pages_beyond_initial_preview(section):
    rows = [{"rank": index} for index in range(75)]
    kwargs = dict(run_id="run", candidate_id="candidate", candidate_api_payload={},
                  matrix_row={}, strategy_summary={}, benchmark_series=None,
                  benchmark_status={}, rich_detail_payload={section: rows})
    result = project_candidate_artifact_detail(**kwargs, section_page=(section, 7, 10))
    assert result["rows"] == rows[60:70]
    assert result["total_rows"] == 75
    assert result["has_next"] is True
    last = project_candidate_artifact_detail(**kwargs, section_page=(section, 8, 10))
    assert last["rows"] == rows[70:]
    assert last["total_pages"] == 8
    assert last["has_next"] is False


def test_raw_candidate_page_keeps_verified_total_not_current_page_size():
    payload = {"table_row_counts": {"holdings": 125}}
    service = SimpleNamespace(
        payloads=SimpleNamespace(load_persisted_parameter_matrix_payload=lambda *_: {}),
        candidate_detail_contract=SimpleNamespace(load_sections=lambda *a, **kw: payload),
        _project_candidate_detail_payload=lambda *a, **kw: {"holding_rows": [{"rank": n} for n in range(50, 100)]},
    )
    page = AppAPIService._candidate_backtest_detail_section(service, "run", "candidate", "holding_rows", page=2, page_size=50)
    assert page["total_rows"] == 125
    assert page["total_pages"] == 3
    assert page["has_next"] is True
