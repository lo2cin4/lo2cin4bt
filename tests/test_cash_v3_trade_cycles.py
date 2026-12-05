"""Two complete cash trade cycles through the sealed Rust route and App readers."""
import json
from dataclasses import replace

import pytest

from backtester.EngineRequest_backtester import build_engine_request
from app.runtime import AppRuntimeService
from app.api.cash_financial_detail_contract import CashFinancialDetailContractService
from app.api.cash_valuation_detail_contract import CashValuationDetailContractService
from tests.test_cash_v3_evaluation_policy_integration import _cash_request_and_case, _run_cash


def cycle_case(*, fee=0, partial_exit=False, terminal_exit=False):
    _, case = _cash_request_and_case(
        start_mode="cold_start", history_start="2024-01-02", scoring_start="2024-01-02",
        scoring_end_exclusive="2024-01-12", first_close=1,
    )
    config = case.config
    config["computed_fields"] = []
    config["signals"] = {
        "entry": {"field": "close", "op": "gt", "right": 10},
        "exit": {"field": "close", "op": "lt", "right": 10}, "target_weight": 1,
    }
    config["simulation"]["cash_quantity_capability"]["fee_model"]["fixed_fee_atoms"] = str(fee)
    closes = [12, 13, 8, 8, 12, 13, 8, 8]
    if terminal_exit:
        closes = [12, 13, 13, 13, 13, 13, 13, 8]
    opens = [12, 10, 14, 9, 10, 11, 12, 7]
    execution = tuple({
        **row, "open": float(op), "close": float(close),
        "high": float(max(op, close) + 1), "low": float(min(op, close) - 1),
        "volume": 100.0 if partial_exit and i == 2 else 100_000.0,
    } for i, (row, op, close) in enumerate(zip(case.execution_rows, opens, closes, strict=True)))
    request = build_engine_request(config, window={
        "history_start": "2024-01-02", "start": "2024-01-02", "end": "2024-01-11",
    })
    return request, replace(case, request=request, execution_rows=execution)


@pytest.mark.parametrize("fee", [0, 100])
def test_two_full_cycles_reconcile_exact_cash_and_closed_positions(tmp_path, fee):
    request, case = cycle_case(fee=fee)
    result, events, nav = _run_cash(request=request, case=case, tmp_path=tmp_path)
    fills = [json.loads(s) for s in events.loc[events.event_kind == "fill", "canonical_payload"]]
    assert [r["side"] for r in fills] == ["Buy", "Sell", "Buy", "Sell"]
    assert [r["quantity_decimal"] for r in fills] == ["833", "833", "763", "763"]
    assert [r["price_decimal"] for r in fills] == ["1000", "900", "1100", "700"]
    assert [r["fee_decimal"] for r in fills] == [str(fee)] * 4
    expected_cash = 611500 - fee * 4
    assert result["cash_ledger_result"].cash_atoms == str(expected_cash)
    assert result["cash_ledger_result"].position_quantity_atoms == "0"
    assert result["cash_ledger_result"].position_basis_atoms == "0"
    assert result["cash_ledger_result"].realized_pnl_atoms == str(expected_cash - 1000000)
    assert result["cash_valuation_result"].final_nav_atoms == str(expected_cash)
    assert result["cash_valuation_result"].terminal_position_open is False
    assert len(nav) == 8
    assert nav.position_quantity_atoms.tolist() == ["0", "833", "833", "0", "0", "763", "763", "0"]
    assert nav.loc[nav.position_quantity_atoms == "0", "position_basis_atoms"].eq("0").all()
    assert nav.loc[nav.position_quantity_atoms == "0", "entry_fee_pool_atoms"].eq("0").all()
    assert len(events.loc[events.event_kind == "accepted_order"]) == 4


def test_partial_exit_sells_only_available_capacity_then_retries_remaining(tmp_path):
    request, case = cycle_case(partial_exit=True)
    result, events, nav = _run_cash(request=request, case=case, tmp_path=tmp_path)
    fills = [json.loads(s) for s in events.loc[events.event_kind == "fill", "canonical_payload"]]
    assert [r["side"] for r in fills] == ["Buy", "Sell", "Sell", "Buy", "Sell"]
    assert [r["quantity_decimal"] for r in fills[:3]] == ["833", "100", "733"]
    assert nav.position_quantity_atoms.iloc[3] == "733"
    assert result["cash_ledger_result"].position_quantity_atoms == "0"
    assert len({r["order_id"] for r in fills}) == 5


def test_terminal_exit_without_next_open_is_not_silently_ignored(tmp_path):
    request, case = cycle_case(terminal_exit=True)
    with pytest.raises(RuntimeError, match="exit signal has no strict next execution bar"):
        _run_cash(request=request, case=case, tmp_path=tmp_path)


def test_reentry_future_open_changes_fill_not_submitted_quantity_or_prior_cycle(tmp_path_factory):
    root = tmp_path_factory.mktemp("causal_cycle")
    request, case = cycle_case()
    _, before_events, before_nav = _run_cash(request=request, case=case, tmp_path=root / "a")
    changed_rows = list(case.execution_rows)
    changed_rows[5] = {**changed_rows[5], "open": 15.0, "high": 16.0}
    _, after_events, after_nav = _run_cash(
        request=request, case=replace(case, execution_rows=tuple(changed_rows)), tmp_path=root / "b",
    )
    def payloads(events, kind):
        return [json.loads(row) for row in events.loc[events.event_kind == kind, "canonical_payload"]]
    before_orders = payloads(before_events, "accepted_order")
    after_orders = payloads(after_events, "accepted_order")
    assert before_orders[2]["quantity_decimal"] == after_orders[2]["quantity_decimal"] == "763"
    before_fills = payloads(before_events, "fill")
    after_fills = payloads(after_events, "fill")
    assert before_fills[:2] == after_fills[:2]
    assert before_fills[2]["quantity_decimal"] == "763"
    assert after_fills[2]["quantity_decimal"] == "611"
    assert before_nav.iloc[:5].equals(after_nav.iloc[:5])


def test_closed_cycles_commit_and_read_through_app_with_realized_pnl_current(tmp_path_factory):
    tmp_path = tmp_path_factory.mktemp("cycle_app")
    runtime = AppRuntimeService(tmp_path)
    run_id = "cycles"
    request, case = cycle_case(fee=100)
    snapshot = runtime.registry.build_run_paths(run_id)["snapshot_dir"]
    snapshot.mkdir(parents=True, exist_ok=True)
    (snapshot / "strategy_run.json").write_text(json.dumps(case.config), encoding="utf8")
    result, _, _ = _run_cash(request=request, case=case, tmp_path=snapshot / "managed_artifacts")
    ledger = result["cash_ledger_result"]
    runtime._run_result_validation_stage(
        run_id=run_id, stage_status=runtime._new_stage_status(run_id, "autorunner"),
        backtest_results=result, engine_request=request,
        source_bundle_id=ledger.source_bundle_id, source_content_hash=ledger.source_content_hash,
        emit=lambda *_: None,
    )
    runtime._write_backtest_result_index(run_id, result)
    artifacts = runtime._collect_autorunner_artifacts(
        backtest_results=result, metrics_summary=None, stat_summary=None,
    )
    runtime._publish_result_package(
        run_id=run_id, workflow="backtest", artifacts=artifacts, backtest_results=result,
        artifact_manifest=runtime._build_artifact_manifest(run_id, artifacts),
    )
    finance = CashFinancialDetailContractService(runtime.registry).load_page(run_id, ledger.strategy_id)
    valuation = CashValuationDetailContractService(runtime.registry).load_page(run_id, ledger.strategy_id)
    projection = CashFinancialDetailContractService(runtime.registry).load_projection_page(
        run_id, ledger.strategy_id, family="trade_cycles")
    assert projection["available"] is True
    assert projection["trade_summary"]["completed_count"] == 2
    assert projection["trade_summary"]["open_count"] == 0
    assert projection["trade_summary"]["completed_net_realized_atoms"] == ledger.realized_pnl_atoms == "-388900"
    assert len(projection["rows"]) == 2
    assert all(row["completed"] and row["unrealized_pnl_atoms"] == "0"
               and row["total_pnl_atoms"] == row["net_realized_atoms"] for row in projection["rows"])
    assert [row["fees_atoms"] for row in projection["rows"]] == ["200", "200"]
    assert len(finance["rows"]["fills"]) == 4
    assert [row["side"] for row in finance["rows"]["fills"]] == ["Buy", "Sell", "Buy", "Sell"]
    assert valuation["realized_pnl_atoms"] == "-388900"
    assert valuation["final_nav_atoms"] == "611100"
    assert valuation["terminal_position_open"] is False
    # Altering only a claimed closed PnL must fail even with untouched valid files.
    with pytest.raises(ValueError, match="realized PnL differs"):
        runtime._validate_cash_ledger_result(
            run_id=run_id, result=replace(ledger, realized_pnl_atoms="0"),
        )
