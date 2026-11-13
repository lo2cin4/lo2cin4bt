from pathlib import Path

import pandas as pd
import pytest

from app.runtime.runtime import AppRuntimeService
from tests.test_app_runtime_smoke import (
    _no_trade_flat_valuation_fixture,
    _validate_no_trade_flat_valuation,
)


def test_valuation_projection_preserves_checks_and_shared_rows(tmp_path: Path, monkeypatch):
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    read = pd.read_parquet
    original_to_dict = pd.DataFrame.to_dict
    seen = []

    def track(self, *args, **kwargs):
        seen.append(tuple(self.columns))
        return original_to_dict(self, *args, **kwargs)

    monkeypatch.setattr(pd.DataFrame, "to_dict", track)

    def load(*args, **kwargs):
        frame = read(*args, **kwargs)
        frame["unrelated_extra"] = "retained for shared wallet"
        return frame

    monkeypatch.setattr(pd, "read_parquet", load)
    _validate_no_trade_flat_valuation(runtime, run_id="run", result=valuation, ledger_result=ledger)
    assert "unrelated_extra" not in seen[-1]
    assert "event_time_ns" not in seen[-1]

    def invalid(*args, **kwargs):
        frame = load(*args, **kwargs)
        frame.loc[0, "mark_price_atoms"] = "not-an-integer"
        return frame

    monkeypatch.setattr(pd, "read_parquet", invalid)
    with pytest.raises(ValueError, match="exact atoms are invalid"):
        _validate_no_trade_flat_valuation(runtime, run_id="run", result=valuation, ledger_result=ledger)

    shared_rows = []
    def shared(*args, **kwargs):
        frame = load(*args, **kwargs)
        frame["account_scope"] = "shared_candidate_wallet"
        return frame
    monkeypatch.setattr(pd, "read_parquet", shared)
    monkeypatch.setattr(
        "runtime_contracts.cash_portfolio_projection.validate_portfolio_row",
        lambda row, currency, **kwargs: shared_rows.append(row),
    )
    _validate_no_trade_flat_valuation(runtime, run_id="run", result=valuation, ledger_result=ledger)
    assert len(shared_rows) == 5
    assert all(row["unrelated_extra"] == "retained for shared wallet" for row in shared_rows)


