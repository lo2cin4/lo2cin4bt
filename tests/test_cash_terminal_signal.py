"""A final-close signal without a following open is not a no-signal result."""
import pytest

from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from tests.test_cash_v3_evaluation_policy_integration import (
    _cash_request_and_case, _sealed_cash_bundle,
)


def test_cash_last_close_entry_without_next_open_fails_explicitly(tmp_path):
    request, case = _cash_request_and_case(
        start_mode="cold_start", history_start="2024-01-02",
        scoring_start="2024-01-02", scoring_end_exclusive="2024-01-05", first_close=1,
    )
    # Closes 1,2,3: SMA3 becomes ready only on the final close; entry is true there.
    bundle = _sealed_cash_bundle(request=request, case=case, tmp_path=tmp_path)
    with pytest.raises(RuntimeError, match="entry signal has no strict next execution bar"):
        UnifiedBacktestRunnerBacktester().run(market_data_bundle=bundle, engine_request=request)
