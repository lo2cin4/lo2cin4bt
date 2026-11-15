"""Regression tests crossing runtime validation, committed package and API."""
from dataclasses import replace

import pytest

from app.api.cash_financial_detail_contract import (
    CashFinancialDetailContractService, CashFinancialDetailError,
)
from app.api.service import AppAPIService
from app.api.cash_valuation_detail_contract import (
    CashValuationDetailContractService,
    CashValuationDetailError,
)
from app.runtime import AppRuntimeService
from tests.test_app_runtime_smoke import (
    _no_trade_flat_engine_request,
    _no_trade_flat_valuation_fixture,
    _rewrite_flat_valuation_rows,
)
from tests.test_cash_valuation_detail_contract import _valuation_row, _publish_valuation, _service


def test_waiting_flat_row_is_legal_before_later_entry(tmp_path):
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    # A filled result may contain flat marks before the first execution.
    ledger = replace(ledger, status="filled", position_quantity_atoms="1")
    def enter(frame):
        for key, value in {
            "cash_atoms": "900000", "position_quantity_atoms": "1",
            "position_basis_atoms": "100000", "market_value_atoms": "100000",
        }.items():
            frame.loc[2:, key] = value
    valuation = replace(
        _rewrite_flat_valuation_rows(valuation, enter), terminal_position_open=True,
    )
    result = runtime._validate_cash_valuation_result(
        run_id="waiting", result=valuation, ledger_result=ledger,
    )
    assert result["status"] == "valid"


@pytest.mark.parametrize("invalid_column", [None, "position_basis_atoms", "entry_fee_pool_atoms"])
def test_api_flat_row_has_exact_zero_basis_and_fees(invalid_column):
    row = _valuation_row(0)
    for key in ("position_quantity_atoms", "position_basis_atoms", "entry_fee_pool_atoms",
                "market_value_atoms", "unrealized_atoms"):
        row[key] = "0"
    row["nav_atoms"] = row["cash_atoms"]
    if invalid_column:
        row[invalid_column] = "1"
        with pytest.raises(CashValuationDetailError):
            CashValuationDetailContractService._validate_row(row, {"currency": "USD"})
    else:
        assert CashValuationDetailContractService._validate_row(
            row, {"currency": "USD"}
        )["nav_atoms"] == "1000"


def _publish_no_trade(tmp_path):
    runtime = AppRuntimeService(tmp_path)
    run_id = "no-trade-readthrough"
    artifact_dir = runtime.registry.build_run_paths(run_id)["snapshot_dir"] / "source_cash"
    artifact_dir.mkdir(parents=True)
    ledger, valuation = _no_trade_flat_valuation_fixture(artifact_dir)
    results = {
        "result_type": "cash_ledger_only", "cash_ledger_result": ledger,
        "cash_valuation_result": valuation, "_cash_runtime_reason": "no_entry_signal",
        "_market_data_bundle_hash": "b" * 64, "market_data_bundle_id": "bundle-1",
        "portfolio_results": [], "results": [],
    }
    runtime._run_result_validation_stage(
        run_id=run_id, stage_status=runtime._new_stage_status(run_id, "autorunner"),
        backtest_results=results, engine_request=_no_trade_flat_engine_request(),
        source_bundle_id="bundle-1", source_content_hash="b" * 64,
        emit=lambda *_: None,
    )
    runtime._write_backtest_result_index(run_id, results)
    artifacts = runtime._collect_autorunner_artifacts(
        backtest_results=results, metrics_summary=None, stat_summary=None,
    )
    runtime._publish_result_package(
        run_id=run_id, workflow="backtest", artifacts=artifacts,
        backtest_results=results,
        artifact_manifest=runtime._build_artifact_manifest(run_id, artifacts),
    )
    return runtime, run_id, ledger.strategy_id


def test_no_trade_validation_survives_commit_and_api_read(tmp_path):
    runtime, run_id, candidate = _publish_no_trade(tmp_path)
    valuation = CashValuationDetailContractService(runtime.registry).load_page(run_id, candidate)
    assert len(valuation["rows"]) == 5
    assert valuation["final_nav_atoms"] == "1000000"
    finance = CashFinancialDetailContractService(runtime.registry).load_page(run_id, candidate)
    assert finance["status"] == "no_trade"
    assert finance["retention"]["event_count"] == "0"
    assert finance["rows"] == {"orders": [], "fills": [], "marks": [], "borrow_fees": []}
    assert finance["pagination"]["has_next"] is False
    api = AppAPIService.__new__(AppAPIService)
    api.registry = runtime.registry
    from app.api.metrics_contract_payload import MetricsContractPayloadService
    api.metrics_contract_payload = MetricsContractPayloadService(runtime.registry)
    api.cash_financial_detail_contract = CashFinancialDetailContractService(runtime.registry)
    detail = api._cash_ledger_initial_detail_projection(run_id, candidate)
    assert detail["result_type"] == "cash_ledger_only"
    assert detail["performance_claims"] is False
    with pytest.raises(CashFinancialDetailError):
        api.cash_financial_detail_contract.load_page(run_id, candidate, cursor="forged")
    with pytest.raises(CashFinancialDetailError):
        api.cash_financial_detail_contract.load_page(run_id, candidate + ":wrong")


def test_cash_selected_summary_uses_own_committed_candidate_and_rejects_mismatch(tmp_path):
    import json
    from types import SimpleNamespace
    from app.runtime.registry import AppRegistry
    registry = AppRegistry(tmp_path)
    run_id = "selected-config"
    path = registry.build_run_paths(run_id)["snapshot_dir"] / "canonical_result_bundle.json"
    candidates = []
    for cid, weight in (("candidate-a", .3), ("candidate-b", .2)):
        candidates.append({"strategy_id": cid, "request_id": cid, "request_hash": cid + "-hash",
            "source_bundle_id": "bundle", "source_content_hash": "source", "config": {"allocation": {"weights": {"VTI": weight}}},
            "run_validation": {"result_validation": {"status": "valid", "result_hash": "a" * 64}}})
    body = {"schema_version": "canonical_result_bundle.v1", "run_id": run_id, "artifact_type": "cash_spot_bundle",
            "validation": {"status": "valid"}, "result_hashes": ["a" * 64], "candidates": candidates}
    path.write_text(json.dumps(body), encoding="utf-8")
    registry.result_packages.publish(run_id=run_id, workflow="walk_forward_analysis",
        candidates=[{"candidate_id": x["strategy_id"]} for x in candidates], artifacts=[{"path": path,
        "artifact_type": "canonical_result_bundle_json", "schema_version": "canonical_result_bundle.v1", "row_count": 1}])
    api = AppAPIService.__new__(AppAPIService)
    api.registry = registry
    api.metrics_contract_payload = SimpleNamespace(_strategy_summary=lambda *_: {"annualization": {"saved": True}})
    api.payloads = SimpleNamespace(_apply_normalized_strategy_summary=lambda summary, config: {**summary, "weights": config["allocation"]["weights"]})
    def cash(cid):
        return {"validation": {"candidate_id": cid, "source_bundle_id": "bundle", "source_content_hash": "source"},
                "candidate": {"cash_valuation": {"candidate_id": cid, "request_id": cid, "request_hash": cid + "-hash", "source_bundle_id": "bundle", "source_content_hash": "source"}}}
    assert api._cash_selected_strategy_summary(run_id, "candidate-a", cash("candidate-a"))["weights"]["VTI"] == .3
    selected = api._cash_selected_strategy_summary(run_id, "candidate-b", cash("candidate-b"))
    assert selected["weights"]["VTI"] == .2 and selected["annualization"] == {"saved": True}
    wrong = cash("candidate-b")
    wrong["candidate"]["cash_valuation"]["request_hash"] = "wrong"
    with pytest.raises(ValueError, match="source identity differs"):
        api._cash_selected_strategy_summary(run_id, "candidate-b", wrong)
    with pytest.raises(ValueError, match="ambiguous or missing"):
        api._cash_selected_strategy_summary(run_id, "unknown", cash("unknown"))
    duplicate_run = "duplicate-config"
    duplicate_path = registry.build_run_paths(duplicate_run)["snapshot_dir"] / "canonical_result_bundle.json"
    duplicate = {**body, "run_id": duplicate_run, "candidates": [candidates[0], candidates[0]]}
    duplicate_path.write_text(json.dumps(duplicate), encoding="utf-8")
    registry.result_packages.publish(run_id=duplicate_run, workflow="walk_forward_analysis", candidates=[{"candidate_id": "candidate-a"}], artifacts=[{
        "path": duplicate_path, "artifact_type": "canonical_result_bundle_json", "schema_version": "canonical_result_bundle.v1", "row_count": 1}])
    with pytest.raises(ValueError, match="ambiguous or missing"):
        api._cash_selected_strategy_summary(duplicate_run, "candidate-a", cash("candidate-a"))


@pytest.mark.parametrize("artifact", ["cash_valuation_result.v1", "cash_valuation_series.v1"])
def test_no_trade_financial_read_rejects_tampered_committed_proof_or_series(tmp_path, artifact):
    runtime, run_id, candidate = _publish_no_trade(tmp_path)
    _, path = runtime.registry.result_packages.require_candidate_artifact(
        run_id, candidate, (artifact,),
    )
    # Corrupt only this test's disposable artifact; committed hashes must reject it.
    with path.open("ab") as handle:
        handle.write(b"tampered")
    with pytest.raises(CashFinancialDetailError):
        CashFinancialDetailContractService(runtime.registry).load_page(run_id, candidate)


def test_missing_financial_artifact_is_not_implicitly_no_trade(tmp_path):
    store, *_ = _publish_valuation(tmp_path)
    registry = _service(store).registry
    with pytest.raises(CashFinancialDetailError, match="no verified no-trade proof"):
        CashFinancialDetailContractService(registry).load_page("cash-api-run", "cash:single_backtest:base")


@pytest.mark.parametrize("corruption", ["missing", "request_hash", "series_hash", "capability"])
def test_publisher_rejects_missing_or_stale_no_trade_validation(tmp_path, corruption):
    runtime = AppRuntimeService(tmp_path)
    ledger, valuation = _no_trade_flat_valuation_fixture(tmp_path)
    validation = runtime._validate_cash_valuation_result(
        run_id="test", result=valuation, ledger_result=ledger,
        engine_request=_no_trade_flat_engine_request(), cash_runtime_reason="no_entry_signal",
        runner_bundle_id="bundle-1", runner_bundle_hash="b" * 64,
        source_bundle_id="bundle-1", source_content_hash="b" * 64,
    )
    if corruption == "missing":
        validation = {}
    elif corruption == "request_hash":
        validation["request_hash"] = "c" * 64
    elif corruption == "series_hash":
        validation["artifacts"][0]["sha256"] = "c" * 64
    else:
        validation["no_trade_attestation"]["capability"] = "unsupported"
    with pytest.raises(ValueError, match="request-bound attestation"):
        runtime._write_backtest_result_index("test", {
            "cash_ledger_result": ledger, "cash_valuation_result": valuation,
            "cash_valuation_validation": validation,
        })
