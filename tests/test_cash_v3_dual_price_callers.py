from __future__ import annotations

import copy
import hashlib
import importlib
import json
import os
import sys
from pathlib import Path
from types import SimpleNamespace

import pandas as pd
import pytest
from jsonschema import Draft202012Validator

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from backtester.EngineRequest_backtester import (  # noqa: E402
    build_engine_request,
    canonical_candidate_id,
    strategy_run_from_engine_request,
)
from backtester.StrategyRunConfig_backtester import normalize_strategy_run_config  # noqa: E402
from backtester.UnifiedBacktestRunner_backtester import UnifiedBacktestRunnerBacktester  # noqa: E402
from backtester.ExecutionCapabilityPreflight_backtester import (  # noqa: E402
    ExecutionCapabilityPreflightError,
)
from runtime_contracts.windows_path_io import io_path, read_bytes as io_read_bytes  # noqa: E402
from autorunner.DataLoader_autorunner import DataLoaderAutorunner  # noqa: E402
from validation_workflow.UnifiedPortfolioWFARunner_validation_workflow import (  # noqa: E402
    UnifiedPortfolioWFARunner,
)

EXAMPLE = REPO_ROOT / "backtester/contracts/strategy/examples/strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json"
MATRIX_EXAMPLE = REPO_ROOT / "backtester/contracts/strategy/examples/strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json"


def _v3_capability() -> dict:
    return {
        "schema_version": "cash_quantity_execution.v3",
        "model": "cash_spot_quantity",
        "account_scope": "cash",
        "position_scope": "long_only_netting",
        "settlement_scope": "single_currency",
        "base_currency": "USD",
        "order_type": "market",
        "time_in_force": "ioc",
        "price_basis": "raw_tradable",
        "price_scale": 2,
        "quantity_scale": 0,
        "money_scale": 2,
        "price_increment": 1,
        "quantity_increment": 1,
        "money_increment": 1,
        "rounding": "round_half_even",
        "sizing_rounding": "floor_to_quantity_increment",
        "fee_model": {
            "kind": "fixed_plus_notional_bps",
            "fixed_fee_atoms": "0",
            "notional_bps": 0,
            "fee_currency": "USD",
        },
        "slippage_model": {"kind": "basis_points", "bps": 0},
        "settlement_currency_source": {
            "provider": "fixture",
            "connector": "fixture",
            "canonical_source_id": "settlement_currency",
            "instrument": "SPY",
            "currency_field": "currency",
            "source_identity": "fixture:SPY:USD",
        },
        "raw_price_source": {
            "basis": "raw_tradable",
            "instrument_price_field": "close",
            "execution_price_field": "open",
            "provider": "fixture",
            "connector": "fixture",
            "canonical_source_id": "ohlc_bars",
            "source_identity": "fixture:SPY:bars",
            "corporate_action_policy": "reject_if_unresolved",
        },
        "capacity_policy": {
            "kind": "prior_completed_bar",
            "quantity_field": "volume",
            "completed_at_field": "close_timestamp",
            "source_id_field": "source_id",
            "identity_field": "source_identity",
            "max_fills_per_order": 1,
        },
        "execution_timing": {"mode": "next_bar_open_proxy"},
    }


def _config(
    *, v3: bool = False, workflow: str = "single_backtest", matrix: bool = False
) -> dict:
    config_path = MATRIX_EXAMPLE if matrix else EXAMPLE
    config = json.loads(config_path.read_text(encoding="utf-8"))
    config["platform"]["workflow_id"] = workflow
    if v3:
        config.setdefault("simulation", {})["cash_quantity_capability"] = _v3_capability()
        config["simulation"]["instrument_terms"] = [
            {
                "symbol": symbol,
                "instrument_id": f"fixture:{symbol}",
                "settlement_currency": "USD",
                "corporate_action_status": "none",
            }
            for symbol in config["universe"]["symbols"]
        ]
    return config


def test_cash_v3_loader_handoff_is_explicit_and_must_match_request() -> None:
    default_request = {"simulation": {}}
    assert DataLoaderAutorunner._cash_v3_handoff_spec(
        default_request,
        cash_quantity_capability=None,
        instrument_terms=None,
    ) == {}

    v3_request = {"simulation": {"cash_quantity_capability": _v3_capability(), "instrument_terms": [{"symbol": "SPY"}]}}
    simulation = v3_request["simulation"]
    forwarded = DataLoaderAutorunner._cash_v3_handoff_spec(
        v3_request,
        cash_quantity_capability=simulation["cash_quantity_capability"],
        instrument_terms=simulation["instrument_terms"],
    )
    assert forwarded == {
        "cash_quantity_capability": simulation["cash_quantity_capability"],
        "instrument_terms": simulation["instrument_terms"],
    }
    with pytest.raises(ValueError, match="must match EngineRequest simulation"):
        DataLoaderAutorunner._cash_v3_handoff_spec(
            v3_request,
            cash_quantity_capability={**simulation["cash_quantity_capability"], "base_currency": "EUR"},
            instrument_terms=simulation["instrument_terms"],
        )
    with pytest.raises(ValueError, match="must match EngineRequest simulation"):
        DataLoaderAutorunner._cash_v3_handoff_spec(
            v3_request,
            cash_quantity_capability=simulation["cash_quantity_capability"],
            instrument_terms=simulation["instrument_terms"][:-1],
        )


def test_public_strategy_config_schema_exposes_only_cash_v3_opt_in() -> None:
    schema = json.loads(
        (REPO_ROOT / "backtester/contracts/strategy/strategy-run.schema.json").read_text(
            encoding="utf-8"
        )
    )
    validator = Draft202012Validator(schema)
    config = _config(v3=True)
    assert list(validator.iter_errors(config)) == []

    legacy = copy.deepcopy(config)
    legacy["simulation"]["cash_quantity_capability"]["schema_version"] = (
        "cash_quantity_execution.v2"
    )
    assert list(validator.iter_errors(legacy))


@pytest.mark.parametrize("version", ["cash_quantity_execution.v3", "cash_quantity_execution.v4", "cash_quantity_execution.v5", "cash_quantity_execution.v999"])
def test_wfa_loads_one_bundle_with_explicit_cash_v3_terms(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, version: str
) -> None:
    engine_module = importlib.import_module(
        "validation_workflow.WalkForwardEngine_validation_workflow"
    )
    strategy_config = _config(v3=True, workflow="walk_forward_analysis", matrix=True)
    strategy_config["simulation"]["cash_quantity_capability"]["schema_version"] = version
    config_path = tmp_path / "wfa_cash_v3.json"
    data = SimpleNamespace(
        backtester_config={
            "strategy_run_config": strategy_config,
            "__config_file_path": str(config_path),
        },
        wfa_config={
            "workflow_id": "walk_forward_analysis",
            "windowing": {},
            "optimizer": {},
            "acceptance": {},
            "outputs": {"output_dir": str(tmp_path / "out")},
        },
        file_path=str(config_path),
    )
    bundle = SimpleNamespace(
        bundle_id="sealed-v3-bundle",
        content_hash="a" * 64,
        manifest_path=tmp_path / "manifest.json",
    )
    loader_calls: list[tuple[dict, dict]] = []
    runner_bundle: list[object] = []

    def load_bundle(self, engine_request: dict, **kwargs: object) -> object:
        loader_calls.append((engine_request, dict(kwargs)))
        return bundle

    class FakeWfaRunner:
        def __init__(self, *, market_data_bundle: object, **_kwargs: object) -> None:
            runner_bundle.append(market_data_bundle)

        def run(self) -> object:
            return SimpleNamespace(
                metadata={"window_count": 1},
                selected_optimum={},
                candidate_diagnostics={},
                window_backtests=[],
            )

    class FakeExporter:
        def __init__(self, **_kwargs: object) -> None:
            pass

        def export(self) -> list[str]:
            return []

    monkeypatch.setattr(DataLoaderAutorunner, "load_market_data_bundle", load_bundle)
    monkeypatch.setattr(engine_module, "UnifiedPortfolioWFARunner", FakeWfaRunner)
    monkeypatch.setattr(engine_module, "UnifiedPortfolioWFAExporter", FakeExporter)

    expected = copy.deepcopy(strategy_config["simulation"])
    monkeypatch.setattr(engine_module.WalkForwardEngine, "admission_request", staticmethod(lambda *_args, **_kwargs: {"simulation": copy.deepcopy(expected)}))
    engine = engine_module.WalkForwardEngine(data)
    payload = engine._run_canonical_workflow()
    assert len(loader_calls) == 1
    loaded_request, load_kwargs = loader_calls[0]
    assert loaded_request["simulation"]["cash_quantity_capability"] == expected["cash_quantity_capability"]
    if version.endswith("v999"):
        assert load_kwargs["cash_quantity_capability"] is None
        assert load_kwargs["instrument_terms"] is None
    else:
        assert load_kwargs["cash_quantity_capability"] == expected["cash_quantity_capability"]
        assert load_kwargs["instrument_terms"] == strategy_config["simulation"]["instrument_terms"]
    assert runner_bundle == [bundle]
    assert payload["market_data_bundle"]["bundle_id"] == bundle.bundle_id


def test_generic_ordinary_result_consumer_rejects_cash_ledger_only_bundle(
    tmp_path: Path,
) -> None:
    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    risk_gate_events = tmp_path / "risk_gate_events.parquet"
    pd.DataFrame().to_parquet(risk_gate_events)
    with pytest.raises(RuntimeError, match="missing table path: equity_curve"):
        runner._multi_asset_result_from_rust_compact(  # noqa: SLF001
            item={
                "candidate_id": "cash:single_backtest:base",
                "final_equity": None,
                "total_return": None,
                "active_rebalances": 0,
                "average_turnover": 0.0,
                "result_validation": {
                    "schema_version": "result_validation_report.v1",
                    "status": "valid",
                    "result_hash": "0" * 64,
                },
            },
            assets=["SPY"],
            config={"strategy_id": "cash:single_backtest:base"},
            cost_rate=0.0,
            artifact_bundle={
                "schema_version": "rust_portfolio_result_bundle.v1",
                "artifact_type": "rust_engine_request_bundle",
                "run_id": "cash-candidate-run",
                "candidate_count": 1,
                "bundle_paths": {
                    "cash_financial_events": str(
                        tmp_path / "cash_financial_events.v1.parquet"
                    ),
                    "risk_gate_events": str(risk_gate_events),
                },
            },
            accounting_fast_path="cash_runtime_v230",
        )


def test_ledger_only_result_type_excludes_portfolio_performance_fields() -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult

    result = CashLedgerOnlyResult.from_rust_result(
        {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": "cash:single_backtest:base",
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "status": "filled",
            "currency": "USD",
            "execution_source_row_id": "exec-row-1",
            "destination_row_id": "dest-row-1",
            "prior_capacity_source_row_id": "capacity-row-0",
            "prior_capacity_source_identity": "provider:fixture:volume",
            "starting_cash_atoms": "1000000",
            "cash_atoms": "250000",
            "position_quantity_atoms": "7",
            "position_basis_atoms": "750000",
            "performance_claims": False,
            "artifacts": {
                "financial_events": {
                    "schema_version": "cash_financial_events.v1",
                    "path": "cash_financial_events.v1.parquet",
                    "sha256": "c" * 64,
                },
                "fill_lineage": {
                    "schema_version": "cash_fill_lineage.v1",
                    "path": "cash_fill_lineage.v1.parquet",
                    "sha256": "d" * 64,
                },
            },
        },
        expected_candidate_id="cash:single_backtest:base",
    )

    assert isinstance(result, CashLedgerOnlyResult)
    assert result.cash_atoms == "250000"
    assert result.performance_claims is False
    assert not hasattr(result, "equity_curve")
    assert not hasattr(result, "final_equity")
    assert not hasattr(result, "total_return")


def test_filled_ledger_result_requires_sealed_lineage_identity() -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult

    payload = {
        "schema_version": "cash_ledger_result.v1",
        "result_type": "cash_ledger_only",
        "candidate_id": "cash:single_backtest:base",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "status": "filled",
        "currency": "USD",
        "starting_cash_atoms": "1000000",
        "cash_atoms": "250000",
        "position_quantity_atoms": "7",
        "position_basis_atoms": "750000",
        "performance_claims": False,
        "artifacts": {
            "financial_events": {"schema_version": "cash_financial_events.v1"},
            "fill_lineage": {"schema_version": "cash_fill_lineage.v1"},
        },
    }

    with pytest.raises(ValueError, match="sealed execution lineage"):
        CashLedgerOnlyResult.from_rust_result(
            payload, expected_candidate_id="cash:single_backtest:base"
        )


def test_cash_ledger_runner_verifies_rust_artifact_hashes_and_lineage_binding(
    tmp_path: Path,
) -> None:
    from backtester.BacktestResult_backtester import CashLedgerOnlyResult

    financial = tmp_path / "cash_financial_events.v1.parquet"
    lineage = tmp_path / "cash_fill_lineage.v1.parquet"
    lineage_manifest = tmp_path / "cash_fill_lineage.v1.manifest.json"
    financial.write_bytes(b"rust-owned-financial-artifact")
    lineage.write_bytes(b"rust-owned-lineage-artifact")
    financial_hash = hashlib.sha256(financial.read_bytes()).hexdigest()
    lineage_hash = hashlib.sha256(lineage.read_bytes()).hexdigest()
    lineage_payload = {
        "schema_version": "cash_fill_lineage.v1",
        "run_id": "run-1",
        "candidate_id": "cash:single_backtest:base",
        "input_key": "b" * 64,
        "financial_artifact_sha256": financial_hash,
        "artifact_file_sha256": lineage_hash,
        "row_count": 1,
    }
    manifest_bytes = json.dumps(lineage_payload).encode("utf-8")
    lineage_manifest.write_bytes(manifest_bytes)
    result = CashLedgerOnlyResult(
        schema_version="cash_ledger_result.v1",
        result_type="cash_ledger_only",
        strategy_id="cash:single_backtest:base",
        request_id="request-1",
        request_hash="a" * 64,
        source_bundle_id="bundle-1",
        source_content_hash="b" * 64,
        status="filled",
        currency="USD",
        starting_cash_atoms="1000000",
        cash_atoms="250000",
        position_quantity_atoms="7",
        position_basis_atoms="750000",
        performance_claims=False,
        artifacts={
            "financial_events": {
                "schema_version": "cash_financial_events.v1",
                "path": str(financial),
                "sha256": financial_hash,
            },
            "fill_lineage": {
                "schema_version": "cash_fill_lineage.v1",
                "path": str(lineage),
                "manifest_path": str(lineage_manifest),
                "sha256": lineage_hash,
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
            },
        },
    )

    UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(
        result=result, output_root=tmp_path, expected_run_id="run-1"
    )
    lineage.write_bytes(b"tampered")
    with pytest.raises(RuntimeError, match="fill_lineage hash differs"):
        UnifiedBacktestRunnerBacktester._verify_cash_ledger_artifacts(
            result=result, output_root=tmp_path, expected_run_id="run-1"
        )


def test_cash_valuation_result_is_a_separate_exact_v1_contract() -> None:
    from backtester.BacktestResult_backtester import CashValuationResult

    result = CashValuationResult.from_rust_result(
        {
            "schema_version": "cash_valuation_result.v1",
            "result_type": "cash_valuation",
            "candidate_id": "cash:single_backtest:base",
            "request_id": "request-1",
            "request_hash": "a" * 64,
            "source_bundle_id": "bundle-1",
            "source_content_hash": "b" * 64,
            "currency": "USD",
            "valuation_model_id": "sealed_raw_bar_close_r1",
            "nav_status": "available",
            "series_complete": True,
            "expected_mark_count": "1",
            "observed_mark_count": "1",
            "window_start": "2026-09-01",
            "window_end": "2026-09-02",
            "final_nav_atoms": "1007",
            "terminal_position_open": True,
            "terminal_liquidation": False,
            "performance_claims": False,
            "total_return_status": "unavailable",
            "unavailable_reason": None,
            "artifacts": {
                "valuation_series": {
                    "schema_version": "cash_valuation_series.v1",
                    "path": "C:/tmp/cash_valuation_series.v1.parquet",
                    "manifest_path": "C:/tmp/cash_valuation_series.v1.manifest.json",
                    "sha256": "c" * 64,
                    "manifest_sha256": "d" * 64,
                    "row_count": "1",
                }
            },
        },
        expected_candidate_id="cash:single_backtest:base",
        expected_request_id="request-1",
        expected_request_hash="a" * 64,
        expected_source_bundle_id="bundle-1",
        expected_source_content_hash="b" * 64,
    )

    assert result.schema_version == "cash_valuation_result.v1"
    assert result.nav_status == "available"
    assert result.final_nav_atoms == "1007"
    assert result.performance_claims is False
    assert result.total_return_status == "unavailable"


def test_cash_v3_runner_preserves_and_verifies_rust_owned_valuation_artifact(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backtester.BacktestResult_backtester import CashValuationResult
    from utils.filename_utils import artifact_run_id_from_canonical_id

    candidate_id = "cash:single_backtest:base"
    request_id = "request-1"
    request_hash = "a" * 64
    source_bundle_id = "bundle-1"
    source_content_hash = "b" * 64
    artifact_run_id = artifact_run_id_from_canonical_id(candidate_id)
    financial_path = tmp_path / "cash_financial_events.v1.parquet"
    lineage_path = tmp_path / "cash_fill_lineage.v1.parquet"
    lineage_manifest_path = tmp_path / "cash_fill_lineage.v1.manifest.json"
    long_dir = tmp_path
    while len(str(long_dir / "cash_valuation_series.v1.parquet")) <= 280:
        long_dir = long_dir / f"long-path-segment-{len(long_dir.parts):02d}-0123456789"
    os.makedirs(io_path(long_dir), exist_ok=True)
    series_path = long_dir / "cash_valuation_series.v1.parquet"
    series_manifest_path = long_dir / "cash_valuation_series.v1.manifest.json"
    financial_path.write_bytes(b"financial")
    lineage_path.write_bytes(b"lineage")
    financial_hash = hashlib.sha256(financial_path.read_bytes()).hexdigest()
    lineage_hash = hashlib.sha256(lineage_path.read_bytes()).hexdigest()
    lineage_manifest = {
        "schema_version": "cash_fill_lineage.v1",
        "run_id": artifact_run_id,
        "candidate_id": candidate_id,
        "input_key": source_content_hash,
        "financial_artifact_sha256": financial_hash,
        "artifact_file_sha256": lineage_hash,
        "row_count": 1,
    }
    lineage_manifest_bytes = json.dumps(lineage_manifest).encode("utf-8")
    lineage_manifest_path.write_bytes(lineage_manifest_bytes)
    pd.DataFrame(
        {
            "stable_mark_event_id": ["request-1::valuation_mark:12:close-row-1"],
            "source_row_id": ["close-row-1"],
            "source_identity": ["provider:fixture:SNDK:raw"],
            "event_time_ns": ["1720209600000000000"],
            "available_time_ns": ["1720209601000000000"],
            "sequence_decimal": ["3"],
            "mark_price_atoms": ["10"],
            "cash_atoms": ["7"],
            "position_quantity_atoms": ["100"],
            "position_basis_atoms": ["990"],
            "entry_fee_pool_atoms": ["10"],
            "market_value_atoms": ["1000"],
            "unrealized_atoms": ["0"],
            "nav_atoms": ["1007"],
            "currency": ["USD"],
            "currency_source_identity": ["resolver:fixture:SNDK:USD"],
            "price_scale": ["0"],
            "price_basis": ["raw_tradable"],
            "corporate_action_status": ["none"],
        }
    ).to_parquet(io_path(series_path), index=False)
    assert len(str(series_path)) > 260
    series_hash = hashlib.sha256(io_read_bytes(series_path)).hexdigest()
    series_manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": artifact_run_id,
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": source_bundle_id,
        "source_content_hash": source_content_hash,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": True,
        "expected_mark_count": 1,
        "observed_mark_count": 1,
        "row_count": 1,
        "artifact_file_sha256": series_hash,
        "artifact_path": str(series_path),
    }
    series_manifest_bytes = json.dumps(series_manifest).encode("utf-8")
    with open(io_path(series_manifest_path), "wb") as handle:
        handle.write(series_manifest_bytes)
    ledger_payload = {
        "schema_version": "cash_ledger_result.v1",
        "result_type": "cash_ledger_only",
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": source_bundle_id,
        "source_content_hash": source_content_hash,
        "status": "filled",
        "currency": "USD",
        "starting_cash_atoms": "100000",
        "cash_atoms": "7",
        "position_quantity_atoms": "100",
        "position_basis_atoms": "990",
        "execution_source_row_id": "execution-row-1",
        "destination_row_id": "destination-row-1",
        "prior_capacity_source_row_id": "capacity-row-0",
        "prior_capacity_source_identity": "provider:fixture:volume",
        "performance_claims": False,
        "artifacts": {
            "financial_events": {
                "schema_version": "cash_financial_events.v1",
                "path": str(financial_path),
                "sha256": financial_hash,
                "row_count": 1,
            },
            "fill_lineage": {
                "schema_version": "cash_fill_lineage.v1",
                "path": str(lineage_path),
                "manifest_path": str(lineage_manifest_path),
                "sha256": lineage_hash,
                "manifest_sha256": hashlib.sha256(lineage_manifest_bytes).hexdigest(),
                "financial_artifact_sha256": financial_hash,
                "row_count": 1,
            },
        },
    }
    valuation_payload = {
        "schema_version": "cash_valuation_result.v1",
        "result_type": "cash_valuation",
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": source_bundle_id,
        "source_content_hash": source_content_hash,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": "available",
        "series_complete": True,
        "expected_mark_count": "1",
        "observed_mark_count": "1",
        "window_start": "2026-09-01",
        "window_end": "2026-09-02",
        "final_nav_atoms": "1007",
        "terminal_position_open": True,
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "unavailable_reason": None,
        "artifacts": {
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "path": str(series_path),
                "manifest_path": str(series_manifest_path),
                "sha256": series_hash,
                "manifest_sha256": hashlib.sha256(series_manifest_bytes).hexdigest(),
                "row_count": "1",
            }
        },
    }
    summary = {
        "cash_ledger_result": ledger_payload,
        "cash_valuation_result": valuation_payload,
    }

    class FakeEngine:
        def execute_engine_request(self, *_args: object, **_kwargs: object) -> dict:
            return summary

    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", FakeEngine())
    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    monkeypatch.setattr(
        runner,
        "_direct_artifacts_request",
        lambda _config: (True, str(tmp_path)),
        raising=False,
    )
    monkeypatch.setattr(runner, "_capabilities", lambda **_kwargs: {}, raising=False)
    monkeypatch.setattr(runner, "_execution_plan", lambda _config: {}, raising=False)
    bundle_manifest_path = tmp_path / "bundle-manifest.json"
    bundle_manifest_path.write_text("{}", encoding="utf-8")
    bundle = SimpleNamespace(
        manifest_path=bundle_manifest_path,
        bundle_id=source_bundle_id,
        read_manifest=lambda: {"seal": {"content_hash": source_content_hash}},
    )
    engine_request = {
        "schema_version": "engine_request.v2",
        "request_id": request_id,
        "request_hash": request_hash,
        "strategy": {"strategy_id": candidate_id, "stream_binding": {"execution_stream_id": "execution_1d"}},
        "data_requirements": {"symbols": ["SNDK"]},
        "simulation": {"cash_quantity_capability": {"schema_version": "cash_quantity_execution.v3"}},
    }

    result = runner._run_cash_ledger_only_v3(
        market_data_bundle=bundle,
        engine_request=engine_request,
        strategy_config={},
        export_config={},
    )

    assert result["cash_ledger_result"].schema_version == "cash_ledger_result.v1"
    assert isinstance(result["cash_valuation_result"], CashValuationResult)
    assert result["cash_valuation_result"].final_nav_atoms == "1007"
    assert result["cash_valuation_result"].source_content_hash == source_content_hash
    from dataclasses import replace

    original_result = result["cash_valuation_result"]
    original_artifact = dict(original_result.artifacts["valuation_series"])
    missing_artifact = dict(original_artifact)
    missing_artifact["path"] = str(tmp_path / "missing-cash-valuation-series.parquet")
    with pytest.raises(
        RuntimeError, match="cash_valuation_artifact_invalid: series path is unavailable"
    ):
        UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
            result=replace(
                original_result,
                artifacts={"valuation_series": missing_artifact},
            ),
            output_root=tmp_path,
            expected_run_id=artifact_run_id,
        )
    escaped_path = tmp_path.parent / "escaped-cash-valuation-series.parquet"
    with open(io_path(escaped_path), "wb") as handle:
        handle.write(io_read_bytes(series_path))
    escaped_artifact = dict(original_artifact)
    escaped_artifact["path"] = str(escaped_path)
    with pytest.raises(
        RuntimeError, match="cash_valuation_artifact_invalid: series path is unavailable"
    ):
        UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
            result=replace(
                original_result,
                artifacts={"valuation_series": escaped_artifact},
            ),
            output_root=tmp_path,
            expected_run_id=artifact_run_id,
        )
    with open(io_path(series_path), "wb") as handle:
        handle.write(b"tampered-after-engine-return")
    with pytest.raises(RuntimeError, match="cash_valuation_artifact_invalid: series hash differs"):
        UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
            result=original_result,
            output_root=tmp_path,
            expected_run_id=artifact_run_id,
        )


def _cash_valuation_artifact_fixture(
    tmp_path: Path,
    *,
    row_updates: dict[str, str] | None = None,
    observed_mark_count: int = 1,
) -> tuple[object, str]:
    from backtester.BacktestResult_backtester import CashValuationResult
    from utils.filename_utils import artifact_run_id_from_canonical_id

    candidate_id = "cash:single_backtest:base"
    request_id = "flat-request"
    request_hash = "a" * 64
    source_bundle_id = "flat-bundle"
    source_content_hash = "b" * 64
    run_id = artifact_run_id_from_canonical_id(candidate_id)
    series_path = tmp_path / "cash_valuation_series.v1.parquet"
    manifest_path = tmp_path / "cash_valuation_series.v1.manifest.json"
    row = {
        "stable_mark_event_id": "flat-request::valuation_mark:1:close-1",
        "source_row_id": "close-1",
        "source_identity": "provider:fixture:SNDK:raw",
        "event_time_ns": "10",
        "available_time_ns": "11",
        "sequence_decimal": "1",
        "mark_price_atoms": "100",
        "cash_atoms": "1000",
        "position_quantity_atoms": "0",
        "position_basis_atoms": "0",
        "entry_fee_pool_atoms": "0",
        "market_value_atoms": "0",
        "unrealized_atoms": "0",
        "nav_atoms": "1000",
        "currency": "USD",
        "currency_source_identity": "resolver:fixture:SNDK:USD",
        "price_scale": "2",
        "price_basis": "raw_tradable",
        "corporate_action_status": "none",
    }
    row.update(row_updates or {})
    pd.DataFrame([row]).to_parquet(io_path(series_path), index=False)
    series_hash = hashlib.sha256(io_read_bytes(series_path)).hexdigest()
    manifest = {
        "schema_version": "cash_valuation_series.v1",
        "run_id": run_id,
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": source_bundle_id,
        "source_content_hash": source_content_hash,
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "series_complete": True,
        "expected_mark_count": observed_mark_count,
        "observed_mark_count": observed_mark_count,
        "row_count": observed_mark_count,
        "artifact_file_sha256": series_hash,
    }
    manifest_bytes = json.dumps(manifest, separators=(",", ":")).encode("utf-8")
    manifest_path.write_bytes(manifest_bytes)
    result = CashValuationResult(
        schema_version="cash_valuation_result.v1",
        result_type="cash_valuation",
        strategy_id=candidate_id,
        request_id=request_id,
        request_hash=request_hash,
        source_bundle_id=source_bundle_id,
        source_content_hash=source_content_hash,
        currency="USD",
        valuation_model_id="sealed_raw_bar_close_r1",
        nav_status="available",
        series_complete=True,
        expected_mark_count=str(observed_mark_count),
        observed_mark_count=str(observed_mark_count),
        window_start="2026-09-01",
        window_end="2026-09-02",
        final_nav_atoms="1000",
        terminal_position_open=False,
        terminal_liquidation=False,
        performance_claims=False,
        total_return_status="unavailable",
        unavailable_reason=None,
        artifacts={
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "path": str(series_path),
                "manifest_path": str(manifest_path),
                "sha256": series_hash,
                "manifest_sha256": hashlib.sha256(manifest_bytes).hexdigest(),
                "row_count": str(observed_mark_count),
            }
        },
    )
    return result, run_id


def test_cash_valuation_verifier_accepts_exact_flat_mark(tmp_path: Path) -> None:
    result, run_id = _cash_valuation_artifact_fixture(tmp_path)

    UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
        result=result,
        output_root=tmp_path.resolve(),
        expected_run_id=run_id,
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("position_basis_atoms", "1"),
        ("entry_fee_pool_atoms", "1"),
        ("unrealized_atoms", "1"),
        ("market_value_atoms", "1"),
        ("nav_atoms", "1001"),
    ],
)
def test_cash_valuation_verifier_rejects_inconsistent_flat_marks(
    tmp_path: Path, field: str, value: str
) -> None:
    result, run_id = _cash_valuation_artifact_fixture(
        tmp_path, row_updates={field: value}
    )

    with pytest.raises(
        RuntimeError,
        match="cash_valuation_artifact_invalid: exact accounting identity differs",
    ):
        UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
            result=result,
            output_root=tmp_path.resolve(),
            expected_run_id=run_id,
        )


def test_cash_valuation_verifier_rejects_series_row_count_mismatch(
    tmp_path: Path,
) -> None:
    result, run_id = _cash_valuation_artifact_fixture(
        tmp_path, observed_mark_count=2
    )

    with pytest.raises(
        RuntimeError,
        match="cash_valuation_artifact_invalid: series row count differs",
    ):
        UnifiedBacktestRunnerBacktester._verify_cash_valuation_artifacts(
            result=result,
            output_root=tmp_path.resolve(),
            expected_run_id=run_id,
        )


@pytest.mark.parametrize(
    ("identity_key", "wrong_value"),
    [
        ("candidate_id", "other:single_backtest:base"),
        ("source_content_hash", "e" * 64),
    ],
)
def test_cash_valuation_parser_rejects_wrong_candidate_or_sealed_source(
    identity_key: str, wrong_value: str
) -> None:
    from backtester.BacktestResult_backtester import CashValuationResult

    payload = {
        "schema_version": "cash_valuation_result.v1",
        "result_type": "cash_valuation",
        "candidate_id": "cash:single_backtest:base",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": "unavailable",
        "series_complete": False,
        "expected_mark_count": "2",
        "observed_mark_count": "1",
        "window_start": "2026-09-01",
        "window_end": "2026-09-02",
        "final_nav_atoms": None,
        "terminal_position_open": True,
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "unavailable_reason": "required_mark_source_missing_invalid_or_ambiguous",
        "artifacts": {
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "path": "C:/tmp/series.parquet",
                "manifest_path": "C:/tmp/series.manifest.json",
                "sha256": "c" * 64,
                "manifest_sha256": "d" * 64,
                "row_count": "1",
            }
        },
    }
    payload[identity_key] = wrong_value

    with pytest.raises(ValueError, match="identity mismatch"):
        CashValuationResult.from_rust_result(
            payload,
            expected_candidate_id="cash:single_backtest:base",
            expected_request_id="request-1",
            expected_request_hash="a" * 64,
            expected_source_bundle_id="bundle-1",
            expected_source_content_hash="b" * 64,
        )


def test_cash_valuation_parser_rejects_unavailable_final_nav() -> None:
    from backtester.BacktestResult_backtester import CashValuationResult

    payload = {
        "schema_version": "cash_valuation_result.v1",
        "result_type": "cash_valuation",
        "candidate_id": "cash:single_backtest:base",
        "request_id": "request-1",
        "request_hash": "a" * 64,
        "source_bundle_id": "bundle-1",
        "source_content_hash": "b" * 64,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": "unavailable",
        "series_complete": False,
        "expected_mark_count": "2",
        "observed_mark_count": "1",
        "window_start": "2026-09-01",
        "window_end": "2026-09-02",
        "final_nav_atoms": "1007",
        "terminal_position_open": True,
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "unavailable_reason": "missing_final_mark",
        "artifacts": {
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "path": "C:/tmp/series.parquet",
                "manifest_path": "C:/tmp/series.manifest.json",
                "sha256": "c" * 64,
                "manifest_sha256": "d" * 64,
                "row_count": "1",
            }
        },
    }

    with pytest.raises(ValueError, match="unavailable cash NAV"):
        CashValuationResult.from_rust_result(
            payload,
            expected_candidate_id="cash:single_backtest:base",
            expected_request_id="request-1",
            expected_request_hash="a" * 64,
            expected_source_bundle_id="bundle-1",
            expected_source_content_hash="b" * 64,
        )


def test_cash_v3_runner_accepts_supported_no_entry_flat_valuation_fixture(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    candidate_id = "cash:single_backtest:base"
    request_id = "request-no-entry"
    request_hash = "a" * 64
    bundle_id = "bundle-no-entry"
    source_hash = "b" * 64
    valuation = {
        "schema_version": "cash_valuation_result.v1",
        "result_type": "cash_valuation",
        "candidate_id": candidate_id,
        "request_id": request_id,
        "request_hash": request_hash,
        "source_bundle_id": bundle_id,
        "source_content_hash": source_hash,
        "currency": "USD",
        "valuation_model_id": "sealed_raw_bar_close_r1",
        "nav_status": "available",
        "series_complete": True,
        "expected_mark_count": "2",
        "observed_mark_count": "2",
        "window_start": "2026-09-01",
        "window_end": "2026-09-02",
        "final_nav_atoms": "100000",
        "terminal_position_open": False,
        "terminal_liquidation": False,
        "performance_claims": False,
        "total_return_status": "unavailable",
        "unavailable_reason": None,
        "artifacts": {
            "valuation_series": {
                "schema_version": "cash_valuation_series.v1",
                "path": str(tmp_path / "series.parquet"),
                "manifest_path": str(tmp_path / "series.manifest.json"),
                "sha256": "c" * 64,
                "manifest_sha256": "d" * 64,
                "row_count": "2",
            }
        },
    }
    summary = {
        "cash_ledger_result": {
            "schema_version": "cash_ledger_result.v1",
            "result_type": "cash_ledger_only",
            "candidate_id": candidate_id,
            "request_id": request_id,
            "request_hash": request_hash,
            "source_bundle_id": bundle_id,
            "source_content_hash": source_hash,
            "status": "no_trade",
            "currency": "USD",
            "starting_cash_atoms": "100000",
            "cash_atoms": "100000",
            "position_quantity_atoms": "0",
            "position_basis_atoms": "0",
            "performance_claims": False,
            "artifacts": {},
        },
        "cash_runtime": {"status": "no_trade", "reason": "no_entry_signal"},
        "cash_valuation_result": valuation,
    }

    class FakeEngine:
        def execute_engine_request(self, *_args: object, **_kwargs: object) -> dict:
            return summary

    bridge = importlib.import_module("runtime_transport.rust_core_bridge")
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", FakeEngine())
    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    monkeypatch.setattr(runner, "_direct_artifacts_request", lambda _config: (True, str(tmp_path)), raising=False)
    monkeypatch.setattr(runner, "_capabilities", lambda **_kwargs: {}, raising=False)
    monkeypatch.setattr(runner, "_execution_plan", lambda _config: {}, raising=False)
    verification_calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        runner,
        "_verify_cash_valuation_artifacts",
        lambda **kwargs: verification_calls.append(kwargs),
        raising=False,
    )
    bundle = SimpleNamespace(
        manifest_path=tmp_path / "bundle-manifest.json",
        bundle_id=bundle_id,
        read_manifest=lambda: {"seal": {"content_hash": source_hash}},
        load_execution_timeline=lambda: pd.DataFrame(
            {"session_label": ["2026-09-01", "2026-09-02"]}
        ),
    )
    engine_request = {
        "schema_version": "engine_request.v2",
        "request_id": request_id,
        "request_hash": request_hash,
        "workflow": {"window": {"start": "2026-09-01", "end": "2026-09-02"}},
        "strategy": {
            "strategy_id": candidate_id,
            "stream_binding": {"execution_stream_id": "execution_1d"},
            "decision_plan": {"signals": {"target_weight": 1}},
        },
        "data_requirements": {"symbols": ["SNDK"]},
        "simulation": {"cash_quantity_capability": {"schema_version": "cash_quantity_execution.v3"}},
    }

    result = runner._run_cash_ledger_only_v3(
        market_data_bundle=bundle,
        engine_request=engine_request,
        strategy_config={},
        export_config={},
    )

    assert result["cash_ledger_result"].status == "no_trade"
    assert result["cash_ledger_result"].artifacts == {}
    assert result["cash_ledger_result"].position_quantity_atoms == "0"
    assert result["cash_ledger_result"].position_basis_atoms == "0"
    assert result["cash_valuation_result"].nav_status == "available"
    assert result["cash_valuation_result"].expected_mark_count == "2"
    assert result["cash_valuation_result"].final_nav_atoms == "100000"
    assert result["cash_ledger_result"].artifacts == {}
    assert result["results"] == []
    assert result["_cash_runtime_reason"] == "no_entry_signal"
    assert result["_market_data_bundle_hash"] == result[
        "cash_ledger_result"
    ].source_content_hash
    assert len(verification_calls) == 1

    supported_summary = copy.deepcopy(summary)
    with pytest.raises(ValueError, match="disable liquidation and performance claims"):
        summary["cash_valuation_result"]["performance_claims"] = True
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )
    valuation["performance_claims"] = False
    summary["cash_valuation_result"] = dict(valuation)

    summary.pop("cash_valuation_result")
    with pytest.raises(RuntimeError, match="supported no-entry result lacks"):
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )

    summary.clear()
    summary.update(supported_summary)
    summary["cash_runtime"]["reason"] = "no_entry_signal"
    summary["cash_valuation_result"] = copy.deepcopy(valuation)
    summary["cash_valuation_result"].update(
        {
            "nav_status": "unavailable",
            "series_complete": False,
            "observed_mark_count": "1",
            "final_nav_atoms": None,
            "unavailable_reason": "required_close_available_after_next_session_open",
            "artifacts": {
                "valuation_series": {
                    **valuation["artifacts"]["valuation_series"],
                    "row_count": "1",
                }
            },
        }
    )
    with pytest.raises(RuntimeError, match="no-entry flat NAV series is incomplete"):
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )

    summary.clear()
    summary.update(supported_summary)
    engine_request["strategy"]["decision_plan"]["signals"]["target_weight"] = 0
    with pytest.raises(RuntimeError, match="NAV series is unsupported"):
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )

    engine_request["strategy"]["decision_plan"]["signals"]["target_weight"] = 1
    summary["cash_runtime"]["reason"] = "quantity_tick_floor"
    with pytest.raises(RuntimeError, match="NAV series is unsupported"):
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )

    summary.clear()
    summary.update(supported_summary)
    summary["cash_runtime"]["reason"] = "no_entry_signal"
    summary["cash_valuation_result"].update(
        {
            "expected_mark_count": "3",
            "observed_mark_count": "3",
            "artifacts": {
                "valuation_series": {
                    **valuation["artifacts"]["valuation_series"],
                    "row_count": "3",
                }
            },
        }
    )
    with pytest.raises(RuntimeError, match="no-entry flat NAV series is incomplete"):
        runner._run_cash_ledger_only_v3(
            market_data_bundle=bundle,
            engine_request=engine_request,
            strategy_config={},
            export_config={},
        )


def test_cash_v3_is_explicit_and_stays_on_ordinary_and_matrix_requests_current() -> None:
    ordinary = build_engine_request(_current_cash_config("single_backtest"))
    assert ordinary["simulation"]["cash_quantity_capability"]["schema_version"] == "cash_quantity_execution.v3"
    assert {term["symbol"] for term in ordinary["simulation"]["instrument_terms"]} == {"QQQ"}

    raw = _current_cash_config("parameter_matrix")
    normalized = normalize_strategy_run_config(raw)
    request = build_engine_request(normalized)
    assert request["simulation"]["cash_quantity_capability"] == raw["simulation"]["cash_quantity_capability"]

    runner = object.__new__(UnifiedBacktestRunnerBacktester)
    variants = [
        {"config": {"resolved_params": {"short_ma": 20, "long_ma": 120}}},
        {"config": {"resolved_params": {"short_ma": 30, "long_ma": 150}}},
    ]
    derived = runner._resolved_engine_requests_for_variants(
        engine_request=request,
        variants=variants,
    )
    assert len(derived) == 2
    assert all(item["simulation"]["cash_quantity_capability"] == request["simulation"]["cash_quantity_capability"] for item in derived)
    assert all(item["simulation"]["instrument_terms"] == raw["simulation"]["instrument_terms"] for item in derived)


def test_cash_v3_requires_explicit_complete_instrument_terms_current() -> None:
    from backtester.EngineRequest_backtester import engine_request_hash
    from backtester.ExecutionCapabilityPreflight_backtester import prepare_native

    request = build_engine_request(_current_cash_config("single_backtest"))
    assert request["simulation"]["instrument_terms"]
    for mode in ("missing", "wrong_symbol"):
        invalid = copy.deepcopy(request)
        terms = invalid["simulation"]["instrument_terms"]
        if mode == "missing":
            invalid["simulation"].pop("instrument_terms")
            expected = "instrument_terms is required"
        else:
            terms[0]["symbol"] = "MISMATCH"
            expected = "exactly match data_requirements.symbols"
        invalid["request_hash"] = engine_request_hash(invalid)
        with pytest.raises(ExecutionCapabilityPreflightError, match=expected):
            prepare_native(invalid, compilation=True)


def test_cash_v3_survives_wfa_candidate_request_derivation_current() -> None:
    base = build_engine_request(
        _cash_wfa_terms_fixture(),
        run_scope="single",
    )
    strategy_config = strategy_run_from_engine_request(base)
    strategy_id = strategy_config["metadata"]["strategy_id"]
    candidate_id = canonical_candidate_id(
        strategy_id,
        "walk_forward_analysis",
        "long_ma_120_short_ma_20",
    )

    runner = object.__new__(UnifiedPortfolioWFARunner)
    runner.strategy_config = strategy_config
    runner.workflow_id = "walk_forward_analysis"
    runner.metric_config = copy.deepcopy(strategy_config.get("metricstracker") or {})
    index = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"], utc=True)
    runner.execution_timeline = pd.DataFrame(
        {"session_label": ["2024-01-02", "2024-01-03", "2024-01-04"]},
        index=index,
    )
    market_data = {"close": pd.DataFrame({"QQQ": [400.0, 401.0, 402.0]}, index=index)}

    request = runner._candidate_engine_request(
        {
            "candidate_id": candidate_id,
            "config": strategy_config,
            "params": {"short_ma": 20, "long_ma": 120},
        },
        run_scope="validation_train_window",
        market_data=market_data,
        evaluation_start=pd.Timestamp("2024-01-02", tz="UTC"),
        evaluation_end=pd.Timestamp("2024-01-04", tz="UTC"),
    )
    assert request["simulation"]["cash_quantity_capability"] == base["simulation"]["cash_quantity_capability"]
    assert request["simulation"]["instrument_terms"] == strategy_config["simulation"]["instrument_terms"]


def test_cash_v3_runner_rejects_bundle_without_v2_sidecar_current() -> None:
    request = build_engine_request(_current_cash_config("single_backtest"))
    for role in (None, "cash_execution_evidence"):
        tables = {} if role is None else {
            "cash_execution_evidence": {"role": role}
        }
        manifest = {"schema_version": "market_data_bundle.v3", "tables": tables}
        with pytest.raises(
            ExecutionCapabilityPreflightError, match="cash_execution_evidence"
        ) as rejected:
            UnifiedBacktestRunnerBacktester._validate_cash_v3_sidecar(request, manifest)
        assert rejected.value.code == "cash_v3_sidecar_required"

    manifest = {
        "schema_version": "market_data_bundle.v3",
        "tables": {"cash_execution_evidence": {"role": "cash_execution_evidence_v2"}},
    }
    UnifiedBacktestRunnerBacktester._validate_cash_v3_sidecar(request, manifest)


def _current_cash_config(workflow: str) -> dict:
    config = json.loads(MATRIX_EXAMPLE.read_text(encoding="utf8"))
    config["platform"]["workflow_id"] = workflow
    if workflow != "parameter_matrix":
        config.pop("combo_limits", None)
        config["data"].pop("tradable_benchmark", None)
    return config


def _cash_wfa_terms_fixture() -> dict:
    config = _current_cash_config("walk_forward_analysis")
    config["data"]["price_adjustment"] = "raw"
    config["data"]["bar_time"]["price_model"] = {
        "price_basis": "raw", "corporate_action_policy": "not_available",
    }
    simulation = config["simulation"]
    simulation["cash_quantity_capability"].pop("stock_price_basis_policy", None)
    simulation["cash_quantity_capability"].pop("corporate_actions", None)
    simulation["account"].pop("dividend_settlement_policy", None)
    for terms in simulation["instrument_terms"]:
        terms["corporate_action_status"] = "none"
    return config
