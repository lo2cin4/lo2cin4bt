"""Config-only position blocks share indicators, sealed ingress and cash execution."""
import json
from copy import deepcopy
from dataclasses import replace

import pandas as pd
import pytest

from app.runtime import AppRuntimeService
from backtester.EngineRequest_backtester import build_engine_request, engine_request_hash
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester
from tests.test_cash_v3_trade_cycles import cycle_case
from tests.test_cash_v3_evaluation_policy_integration import _sealed_cash_bundle


def position_case(kind="sma", *, no_trade=False):
    _, case = cycle_case()
    config = deepcopy(case.config)
    if kind == "spread":
        fields = [{"name": "decision", "op": "math.subtract", "source": "close", "right_source": "open"}]
    else:
        fields = [
            {"name": "average", "op": f"indicator.{kind}", "source": "close", "period": 2},
            {"name": "decision", "op": "math.subtract", "source": "close", "right_source": "average"},
        ]
    config["computed_fields"] = fields
    config["signals"] = {"position_decision": {
        "kind": "long_flat", "field": "decision", "positive": "long", "negative": "flat",
        "zero": "flat", "missing": "no_action", "same_target_policy": "hold_until_change",
    }}
    config["allocation"] = {"method": "position_state", "long_weight": 1, "flat_weight": 0}
    config["fill_model"]["actions"] = [{
        "signal": "position_decision", "action": "apply_position_decision", "offset_bars": 1, "price": "open",
    }]
    rows = list(case.execution_rows)
    rows[-1] = {**rows[-1], "open": 8.0}
    if no_trade:
        rows = [{**row, "open": 8.0, "close": 8.0, "high": 9.0, "low": 7.0} for row in rows]
    return config, replace(case, config=config, execution_rows=tuple(rows))


def execute(config, case, root, *, output_dir=None):
    request = build_engine_request(config, window={
        "history_start": "2024-01-02", "start": "2024-01-02", "end": "2024-01-11",
    })
    case = replace(case, request=request)
    bundle = _sealed_cash_bundle(request=request, case=case, tmp_path=root)
    result = UnifiedBacktestRunnerBacktester().run(
        market_data_bundle=bundle, engine_request=request,
        export_config={"output_dir": str(output_dir or (root / "artifacts")), "rust_direct_artifacts": True},
    )
    return request, result


@pytest.mark.parametrize("kind", ["sma", "ema", "spread"])
def test_different_blocks_use_one_cash_lifecycle_with_only_config_changes(tmp_path_factory, kind):
    config, case = position_case(kind)
    normalized = normalize_strategy_run_config(config)
    assert "short_weight" not in normalized["allocation"]
    _, result = execute(config, case, tmp_path_factory.mktemp("blocks"))
    ledger = result["cash_ledger_result"]
    events = pd.read_parquet(ledger.artifacts["financial_events"]["path"])
    fills = [json.loads(row) for row in events.loc[events.event_kind == "fill", "canonical_payload"]]
    assert [row["side"] for row in fills] == ["Buy", "Sell", "Buy", "Sell"]
    assert ledger.position_quantity_atoms == ledger.position_basis_atoms == "0"
    assert int(ledger.cash_atoms) - int(ledger.starting_cash_atoms) == int(ledger.realized_pnl_atoms)


def test_missing_decision_while_holding_does_not_flatten_or_rebalance(tmp_path_factory):
    config, case = position_case()
    config["computed_fields"] = [
        {"name": "not_ready", "op": "indicator.sma", "source": "close", "period": 99},
        {"name": "decision", "op": "transform.where", "source": "close", "condition": "gt",
         "value": 10, "true_value": 1, "false_source": "not_ready"},
    ]
    _, result = execute(config, case, tmp_path_factory.mktemp("hold_missing"))
    ledger = result["cash_ledger_result"]
    events = pd.read_parquet(ledger.artifacts["financial_events"]["path"])
    fills = [json.loads(row) for row in events.loc[events.event_kind == "fill", "canonical_payload"]]
    assert len(fills) == 1 and fills[0]["side"] == "Buy"
    assert ledger.position_quantity_atoms == fills[0]["quantity_decimal"]
    assert result["cash_valuation_result"].terminal_position_open is True


@pytest.mark.parametrize("average_op", ["sma", "ema"])
def test_config_blocks_only_trade_on_actual_crossings(tmp_path_factory, average_op):
    config, case = position_case()
    # The same field graph works with SMA, EMA or any other computed reference.
    # A finite zero means no event, while NaN means that history is not ready.
    config["computed_fields"] = [
        {"name": "average", "op": f"indicator.{average_op}", "source": "close", "period": 2},
        {"name": "spread", "op": "math.subtract", "source": "close", "right_source": "average"},
        {"name": "previous", "op": "transform.lag", "source": "spread", "period": 1},
        {"name": "up_now", "op": "transform.where", "source": "spread", "condition": "gt",
         "value": 0, "true_value": 1, "false_value": 0},
        {"name": "up", "op": "transform.where", "source": "previous", "condition": "le",
         "value": 0, "true_source": "up_now", "false_value": 0},
        {"name": "down_now", "op": "transform.where", "source": "spread", "condition": "lt",
         "value": 0, "true_value": -1, "false_value": 0},
        {"name": "down", "op": "transform.where", "source": "previous", "condition": "ge",
         "value": 0, "true_source": "down_now", "false_value": 0},
        {"name": "decision", "op": "math.add", "source": "up", "right_source": "down"},
    ]
    config["signals"]["position_decision"]["zero"] = "no_action"
    assert normalize_strategy_run_config(config)["signals"]["position_decision"]["zero"] == "no_action"
    if average_op == "sma":
        # Equality on a completed decision bar must preserve the open holding.
        rows = list(case.execution_rows)
        rows[5] = {**rows[5], "close": 12.0}
        case = replace(case, execution_rows=tuple(rows))
    _, result = execute(config, replace(case, config=config), tmp_path_factory.mktemp("strict_cross"))
    events = pd.read_parquet(result["cash_ledger_result"].artifacts["financial_events"]["path"])
    fills = [json.loads(row) for row in events.loc[events.event_kind == "fill", "canonical_payload"]]
    # Already above the average on the first fully known row is not a crossing.
    assert [row["side"] for row in fills] == ["Buy", "Sell"]
    assert result["cash_ledger_result"].position_quantity_atoms == "0"


@pytest.mark.parametrize("mutation", ["negative_short", "legacy_mix", "short_weight"])
def test_long_flat_rejects_ambiguous_or_hidden_short_configuration(mutation):
    config, _ = position_case()
    if mutation == "negative_short":
        config["signals"]["position_decision"]["negative"] = "short"
    elif mutation == "legacy_mix":
        config["signals"]["target_weight"] = 1
    else:
        config["allocation"]["short_weight"] = -1
    with pytest.raises(ValueError):
        normalize_strategy_run_config(config)


@pytest.mark.parametrize("mutation", ["reapply", "fractional", "same_bar"])
def test_cash_blocks_reject_unsupported_semantics_at_both_boundaries(tmp_path_factory, mutation):
    config, case = position_case()
    request = build_engine_request(config, window={
        "history_start": "2024-01-02", "start": "2024-01-02", "end": "2024-01-11",
    })
    root = tmp_path_factory.mktemp("guard")
    bundle = _sealed_cash_bundle(request=request, case=replace(case, request=request), tmp_path=root)
    if mutation == "reapply":
        config["signals"]["position_decision"]["same_target_policy"] = "reapply_target"
        request["strategy"]["decision_plan"]["signals"]["position_decision"]["same_target_policy"] = "reapply_target"
    elif mutation == "fractional":
        config["allocation"]["long_weight"] = 0.5
        request["strategy"]["decision_plan"]["allocation"]["long_weight"] = 0.5
    else:
        config["fill_model"]["actions"][0]["offset_bars"] = 0
        request["simulation"]["fill_model"]["actions"][0]["offset_bars"] = 0
    with pytest.raises(ValueError):
        normalize_strategy_run_config(config)
    # Bypass Python normalization to prove direct Rust admission is also closed.
    request["request_hash"] = engine_request_hash(request)
    from runtime_transport.rust_core_bridge import _ENGINE_SERVICE_CLIENT
    pattern = (
        r"unsupported_runtime_route: cash_quantity_runtime_adapter_unavailable"
        if mutation == "same_bar" else
        r"cash position_decision|position_decision requires|pre.session|offset_bars"
    )
    with pytest.raises(RuntimeError, match=pattern):
        _ENGINE_SERVICE_CLIENT.execute_engine_request(
            request, bundle.read_manifest(), market_data_bundle_root=str(bundle.manifest_path.parent),
            artifact_output_dir=str(root / "rejected"), artifact_run_id="invalid",
        )
    assert not (root / "rejected").exists()


def test_position_blocks_no_trade_passes_app_attestation_current(tmp_path_factory):
    root = tmp_path_factory.mktemp("block_app")
    runtime = AppRuntimeService(root)
    config, case = position_case("spread", no_trade=True)
    snapshot = runtime.registry.build_run_paths("blocks")["snapshot_dir"]
    snapshot.mkdir(parents=True, exist_ok=True)
    (snapshot / "strategy_run.json").write_text(json.dumps(config), encoding="utf8")
    request, result = execute(config, case, snapshot, output_dir=snapshot / "managed_artifacts")
    ledger = result["cash_ledger_result"]
    assert ledger.status == "no_trade"
    runtime._run_result_validation_stage(
        run_id="blocks", stage_status=runtime._new_stage_status("blocks", "autorunner"),
        backtest_results=result, engine_request=request, source_bundle_id=ledger.source_bundle_id,
        source_content_hash=ledger.source_content_hash, emit=lambda *_: None,
    )
    runtime._write_backtest_result_index("blocks", result)
    artifacts = runtime._collect_autorunner_artifacts(
        backtest_results=result, metrics_summary=None, stat_summary=None,
    )
    runtime._publish_result_package(
        run_id="blocks", workflow="backtest", artifacts=artifacts, backtest_results=result,
        artifact_manifest=runtime._build_artifact_manifest("blocks", artifacts),
    )
    from app.api.cash_valuation_detail_contract import CashValuationDetailContractService
    page = CashValuationDetailContractService(runtime.registry).load_page("blocks", ledger.strategy_id)
    assert page["final_nav_atoms"] == "1000000"
    assert len(page["rows"]) == 8
