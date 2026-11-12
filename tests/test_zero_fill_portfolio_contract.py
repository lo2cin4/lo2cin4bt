import copy
import hashlib
import json
from types import SimpleNamespace

import pandas as pd
import pytest

from backtester.BacktestResult_backtester import CashLedgerOnlyResult


def zero_portfolio():
    position = {key: "0" for key in ("quantity_atoms", "basis_atoms", "entry_fee_pool_atoms",
                "realized_pnl_atoms", "market_value_atoms", "unrealized_atoms", "receivable_atoms")}
    position.update(mark_price_atoms="100", source_row_id="source")
    return {"schema_version": "cash_ledger_result.v2", "result_type": "cash_ledger_only",
            "candidate_id": "candidate", "request_id": "request", "request_hash": "hash",
            "source_bundle_id": "bundle", "source_content_hash": "seal", "currency": "USD",
            "account_scope": "shared_candidate_wallet", "status": "no_trade", "performance_claims": False,
            "starting_cash_atoms": "100", "cash_atoms": "100", "nav_atoms": "100", "receivable_atoms": "0",
            "positions": {"SPY": position},
            "artifacts": {"financial_events": {}, "fill_lineage": {}, "execution_projection": {}}}


def test_flat_portfolio_accepts_no_trade_with_native_artifacts():
    result = CashLedgerOnlyResult.from_rust_result(zero_portfolio(), expected_candidate_id="candidate")
    assert result.status == "no_trade"


@pytest.mark.parametrize("mutation", ["missing_lineage", "cash_changed", "position_open"])
def test_no_trade_rejects_missing_artifact_or_nonflat_account(mutation):
    payload = copy.deepcopy(zero_portfolio())
    if mutation == "missing_lineage":
        del payload["artifacts"]["fill_lineage"]
    elif mutation == "cash_changed":
        payload["cash_atoms"] = "99"
    else:
        payload["positions"]["SPY"]["quantity_atoms"] = "1"
    with pytest.raises(ValueError):
        CashLedgerOnlyResult.from_rust_result(payload, expected_candidate_id="candidate")


def test_no_trade_projection_cannot_hide_a_fill(tmp_path):
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    events = tmp_path / "events.bin"
    events.write_bytes(b"financial")
    financial_hash = hashlib.sha256(events.read_bytes()).hexdigest()
    artifacts = {"financial_events": {"schema_version": "cash_financial_events.v1", "path": str(events), "sha256": financial_hash}}
    for key, records in (("fill_lineage", []), ("execution_projection", ["fill"])):
        path = tmp_path / f"{key}.parquet"
        pd.DataFrame({"record_kind": records}).to_parquet(path)
        digest = hashlib.sha256(path.read_bytes()).hexdigest()
        schema = f"cash_{key}.v1"
        manifest = tmp_path / f"{key}.json"
        manifest.write_text(json.dumps({"schema_version": schema, "run_id": "run", "candidate_id": "candidate",
                                      "input_key": "seal", "financial_artifact_sha256": financial_hash}), encoding="utf-8")
        artifacts[key] = {"schema_version": schema, "path": str(path), "sha256": digest, "row_count": len(records),
                          "manifest_path": str(manifest), "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
    result = SimpleNamespace(status="no_trade", schema_version="cash_ledger_result.v2", artifacts=artifacts,
                             strategy_id="candidate", source_content_hash="seal")
    with pytest.raises(RuntimeError, match="projection contains fills"):
        UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=result, output_root=tmp_path, expected_run_id="run")


def test_single_instrument_no_trade_rejects_partial_full_evidence(tmp_path):
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    result = SimpleNamespace(status="no_trade", schema_version="cash_ledger_result.v1",
                             artifacts={"financial_events": {}}, strategy_id="candidate", source_content_hash="seal")
    with pytest.raises(RuntimeError, match="full evidence is incomplete"):
        UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=result, output_root=tmp_path, expected_run_id="run")


def test_single_instrument_no_trade_accepts_bound_empty_full_evidence(tmp_path):
    from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester

    events = tmp_path / "events.bin"
    events.write_bytes(b"empty journal evidence")
    digest = hashlib.sha256(events.read_bytes()).hexdigest()
    artifacts = {"financial_events": {"schema_version": "cash_financial_events.v1", "path": str(events),
                                       "sha256": digest, "row_count": 0}}
    for key in ("fill_lineage", "execution_projection"):
        path = tmp_path / f"{key}.parquet"
        pd.DataFrame({"record_kind": pd.Series(dtype="str")}).to_parquet(path)
        manifest = tmp_path / f"{key}.json"
        schema = f"cash_{key}.v1"
        manifest.write_text(json.dumps({"schema_version": schema, "run_id": "run", "candidate_id": "candidate",
                                        "input_key": "seal", "financial_artifact_sha256": digest}))
        artifacts[key] = {"schema_version": schema, "path": str(path), "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
                          "row_count": 0, "manifest_path": str(manifest),
                          "manifest_sha256": hashlib.sha256(manifest.read_bytes()).hexdigest()}
    result = SimpleNamespace(status="no_trade", schema_version="cash_ledger_result.v1", artifacts=artifacts,
                             strategy_id="candidate", source_content_hash="seal", trade_summary=None)
    UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(result=result, output_root=tmp_path, expected_run_id="run")
