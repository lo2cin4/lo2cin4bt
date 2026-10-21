"""Opt-in read-only oracle against a saved BTC minute result; never reruns it.

Independent pandas arithmetic belongs only in this test, not runtime projections.
Use LO2CIN4BT_ACCEPTANCE_DETAIL_RUN / _CANDIDATE to select the saved acceptance run.
"""

import json
import os
from pathlib import Path

import pandas as pd
import pytest

from app.api.backtest_detail_contract import BacktestDetailContractService
from app.runtime.detail_sources import load_indexed_detail_frames
from app.runtime.registry import AppRegistry


def test_saved_indexed_detail_matches_independent_parquet_oracle():
    run_id = os.environ.get("LO2CIN4BT_ACCEPTANCE_DETAIL_RUN")
    candidate_id = os.environ.get("LO2CIN4BT_ACCEPTANCE_DETAIL_CANDIDATE")
    if not run_id or not candidate_id:
        pytest.skip("saved indexed-detail acceptance result was not selected")
    registry = AppRegistry(Path(os.environ.get(
        "LO2CIN4BT_ACCEPTANCE_DETAIL_ROOT", Path(__file__).resolve().parents[1]
    )))
    store = registry.result_packages
    manifest_before = store.load_committed(run_id)
    summary_record = next(
        row
        for row in manifest_before["artifacts"]
        if row["artifact_type"] == "portfolio_matrix_summary_json"
    )
    summary_path = registry.app_paths["root"] / summary_record["relative_path"]
    store.verify_artifact_path(run_id, summary_path)
    summary = json.loads(summary_path.read_text(encoding="utf-8"))
    frames, source_paths = load_indexed_detail_frames(
        summary["shared_artifact_metadata"],
        managed_root=registry.resolve_run_paths(run_id)["snapshot_dir"]
        / "managed_artifacts",
        candidate_id=candidate_id,
        verify_path=lambda path: store.verify_artifact_path(run_id, path),
    )
    payload = BacktestDetailContractService(registry).load(run_id, candidate_id)
    assert payload["projection_revision"] == "indexed_detail.v3"
    metrics = payload["metrics_matrix"]
    execution = frames["execution_equity_curve"]
    daily = frames["equity_curve"]
    # Decimal JSON transport can round a float by one ULP; it must not change NAV.
    assert [row["value"] for row in payload["equity_series"]] == pytest.approx(
        execution["Equity_value"].tolist(), rel=1e-14, abs=1e-12
    )
    assert metrics["avg_holdings"] == pytest.approx(execution["Selected_count"].mean())
    for source, output in {
        "holdings": "holding_rows",
        "rebalance_audit": "rebalance_rows",
        "rebalance_trades": "allocation_change_rows",
    }.items():
        assert [row["time"] for row in payload[output]] == frames[source][
            "Time"
        ].astype(str).tolist()

    # Portfolio interval outcomes must not be presented as closed asset trades.
    outcomes = frames["rebalance_audit"]["Equity_value"].pct_change().dropna()
    assert payload["data_quality"]["trade_outcome_basis"] == "portfolio_value_intervals"
    assert metrics["win_rate"] == pytest.approx((outcomes > 0).mean())
    assert metrics["average_win"] == pytest.approx(outcomes[outcomes > 0].mean())
    assert metrics["average_loss"] == pytest.approx(outcomes[outcomes < 0].mean())

    contributions = {row["asset"]: row for row in payload["asset_contribution_rows"]}
    for column in daily:
        if column.startswith("Contribution_"):
            asset = column.removeprefix("Contribution_")
            assert contributions[asset]["return_contribution"] == pytest.approx(
                daily[column].sum()
            )
    # This opt-in fixture covers one complete calendar month.
    assert daily["Session_label"].astype(str).str[:7].nunique() == 1
    monthly_return = daily["Equity_value"].iloc[-1] / daily["Equity_value"].iloc[0] - 1
    assert metrics["best_month"] == pytest.approx(monthly_return)
    assert metrics["worst_month"] == pytest.approx(monthly_return)
    underwater = execution["Equity_value"] < execution["Equity_value"].cummax()
    segments = (~underwater).cumsum()
    assert metrics["max_drawdown_duration_periods"] == int(
        underwater.groupby(segments).sum().max()
    )
    session_dates = pd.to_datetime(execution["Session_label"])
    assert (
        metrics["max_drawdown_duration_days"]
        <= (session_dates.max() - session_dates.min()).days
    )
    for path in source_paths:
        store.verify_artifact_path(run_id, path)
    assert store.load_committed(run_id) == manifest_before
