"""Author-independent numerical acceptance for published composition metrics.

Expected values come from the project-local Decimal oracle and fixed input data,
never from the Rust metric implementation under test.
"""

from __future__ import annotations

from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
import os
import json
from pathlib import Path

import pytest

from app.runtime.composition_service import CompositionService
from app.runtime.registry import AppRegistry
import runtime_transport.rust_core_bridge as rust_core_bridge
from runtime_transport.rust_core_bridge import _rust_target_root
from tests.support import independent_metric_oracle as ORACLE
import tests.test_composition_saved_pipeline as saved_pipeline
from tests.test_composition_saved_pipeline import job_for, read_role, save_source


REPO = Path(__file__).resolve().parents[1]
CATALOG_PATH = REPO / "rust/lo2cin4bt_core/src/composition/metric_catalog.rs"
RUNTIME_PATH = _rust_target_root() / "release" / (
    "engine_service_cli.exe" if os.name == "nt" else "engine_service_cli"
)
EXPECTED_RUNTIME_SHA256 = os.getenv("LO2CIN4BT_ACCEPTANCE_EXPECTED_RUNTIME_SHA256")
RUST_SKIP = pytest.mark.skipif(
    not RUNTIME_PATH.is_file() and EXPECTED_RUNTIME_SHA256 is None,
    reason="configured Rust engine_service_cli is absent; pure Decimal oracle checks still run",
)


@pytest.fixture
def reviewed_runtime(monkeypatch):
    assert RUNTIME_PATH.is_file(), f"acceptance runtime missing: {RUNTIME_PATH}"
    before = sha256(RUNTIME_PATH.read_bytes()).hexdigest()
    if EXPECTED_RUNTIME_SHA256 is not None:
        assert before == EXPECTED_RUNTIME_SHA256

    def reviewed_binary_only(binary: Path, crate_name: str) -> list[str]:
        assert Path(binary).resolve() == RUNTIME_PATH.resolve(), crate_name
        assert RUNTIME_PATH.is_file(), f"reviewed runtime disappeared: {RUNTIME_PATH}"
        return [str(RUNTIME_PATH)]

    monkeypatch.setattr(rust_core_bridge, "_ENGINE_SERVICE_BIN", RUNTIME_PATH)
    monkeypatch.setattr(rust_core_bridge, "_rust_source_newer_than", lambda _binary: False)
    monkeypatch.setattr(rust_core_bridge, "_rust_bin_command", reviewed_binary_only)
    yield {"path": str(RUNTIME_PATH), "sha256_before": before}
    after = sha256(RUNTIME_PATH.read_bytes()).hexdigest()
    assert after == before, "reviewed runtime changed during test"
    if EXPECTED_RUNTIME_SHA256 is not None:
        assert after == EXPECTED_RUNTIME_SHA256
D = Decimal


V1_UNAVAILABLE_CONTRACT_FIELDS = {
    "metrics.bah_total_return",
    "metrics.bah_cagr",
    "metrics.bah_sharpe",
    "metrics.benchmark_correlation",
    "metrics.excess_return",
    "metrics.alpha",
    "metrics.beta",
}


def _catalog() -> dict[str, object]:
    raw = CATALOG_PATH.read_text(encoding="utf-8")
    start = raw.index('r#"') + 3
    end = raw.rindex('"#;')
    return json.loads(raw[start:end])


def _canonical_hash(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str).encode()
    return sha256(payload).hexdigest()


def _manifest_path(registry: AppRegistry, run_id: str) -> Path:
    package = registry.result_packages.load_committed(run_id)
    record = next(item for item in package["artifacts"] if item["artifact_type"] == "composition_manifest")
    return registry.result_packages.app_root / record["relative_path"]


def _assert_actual_metric(
    *,
    receipt_path: Path,
    manifest: dict[str, object],
    manifest_path: Path,
    metric_id: str,
    expected: Decimal | None,
    expected_unavailable_reason: str | None = None,
    expected_sample_count: int,
    abs_tol: float = 1e-12,
    rel_tol: float = 1e-9,
    fixture: str,
    input_contract: object,
    test_node: str,
    emit: bool = True,
) -> dict[str, object]:
    namespace, key = metric_id.split(".", 1)
    actual = manifest[namespace][key]
    definition = manifest["metric_definitions"][metric_id]
    catalog = _catalog()[metric_id]
    for metadata_key in ("basis", "unit", "sample_basis"):
        assert definition[metadata_key] == catalog[metadata_key], f"{metric_id}: {metadata_key} mismatch"
    assert definition["sample_count"] == expected_sample_count, (
        f"{metric_id}: sample_count {definition['sample_count']} != {expected_sample_count}"
    )
    if actual["unavailable_reason"] != expected_unavailable_reason:
        raise AssertionError(
            f"{metric_id}: unavailable_reason {actual['unavailable_reason']!r} != {expected_unavailable_reason!r}"
        )
    if expected is None:
        if actual["value"] is not None:
            raise AssertionError(f"{metric_id}: expected null, got {actual['value']!r}")
    else:
        if actual["value"] is None:
            raise AssertionError(f"{metric_id}: expected {expected}, got null")
        error = abs(Decimal(str(actual["value"])) - expected)
        allowed = max(Decimal(str(abs_tol)), Decimal(str(rel_tol)) * abs(expected))
        if error > allowed:
            raise AssertionError(
                f"{metric_id}: actual {actual['value']!r} != expected {expected}; error={error} allowed={allowed}"
            )
    receipt = {
        "schema_version": "lo2cin4bt.actual_metric_comparison_receipt.v1",
        "status": (
            "unavailable_contract_v1" if expected_unavailable_reason is not None else "independent_oracle_pass"
        ),
        "metric_id": metric_id,
        "actual_value": actual["value"],
        "actual_unavailable_reason": actual["unavailable_reason"],
        "independent_expected": None if expected is None else format(expected, "f"),
        "expected_unavailable_reason": expected_unavailable_reason,
        "tolerance": {"absolute": abs_tol, "relative": rel_tol},
        "basis": definition["basis"],
        "unit": definition["unit"],
        "sample_basis": definition["sample_basis"],
        "sample_count": definition["sample_count"],
        "independent_expected_sample_count": expected_sample_count,
        "fixture": fixture,
        "runtime": {"path": str(RUNTIME_PATH), "sha256": sha256(RUNTIME_PATH.read_bytes()).hexdigest()},
        "input_sha256": _canonical_hash(input_contract),
        "manifest_path": str(manifest_path),
        "manifest_sha256": sha256(manifest_path.read_bytes()).hexdigest(),
        "test_node": test_node,
        "test_nodeid": f"tests/test_composition_metrics_independent_oracle.py::{test_node}",
        "test_source": {"path": str(Path(__file__).resolve()), "sha256": sha256(Path(__file__).read_bytes()).hexdigest()},
    }
    if emit:
        with receipt_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(receipt, sort_keys=True) + "\n")
    return receipt


def _record_sensitivity(path: Path, *, test_node: str, detections: dict[str, str]) -> None:
    body = {
        "schema_version": "lo2cin4bt.oracle_harness_sensitivity.v2",
        "scope": "in-memory actual DTO passed through the same independent validator; no Rust/product mutation",
        "test_node": test_node,
        "detections": detections,
        "pending": {
            "source_order_dependency": "pending actual engine variant (23C)",
            "nav_scale_pollution": "pending actual engine variant (23C)",
        },
    }
    path.write_text(json.dumps(body, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def _run_single_source(tmp_path: Path, interval_returns: list[Decimal], seconds: int = 86400):
    registry = AppRegistry(tmp_path)
    save_source(registry, "oracle-source", [0.0, *map(float, interval_returns)], seconds=seconds)
    result = CompositionService(registry).run(job_for(registry, ["oracle-source"]), lambda *_: None)
    assert result["status"] == "completed"
    return registry, result["run_id"]


def test_fixed_decimal_fixture_is_mathematical_sanity_only():
    receipt = ORACLE.fixed_fixture_receipt()
    assert len(receipt["fixture_sha256"]) == 64
    assert receipt["performance"]["var_95"] == "-0.1875"
    assert receipt["performance"]["var_99"] == "-0.1975"
    assert receipt["performance"]["max_drawdown_duration_periods"] == "3"
    assert receipt["cash_trade"]["closed_net_pnl"] == "1.40"
    assert receipt["cash_trade"]["boundary_closed_net_pnl"] == "1.05"
    assert receipt["cash_trade"]["open_cycle_net_pnl"] == "-0.50"
    assert receipt["cash_trade"]["gross_profit"] == "3.70"
    assert receipt["cash_trade"]["gross_loss"] == "2.30"
    assert receipt["cash_trade"]["average_profit"] == "3.70"
    assert receipt["cash_trade"]["average_loss"] == "-2.30"
    assert receipt["cash_trade"]["winning_closed_count"] == "1"
    assert receipt["cash_trade"]["losing_closed_count"] == "1"
    assert receipt["cash_trade"]["flat_closed_count"] == "1"
    assert receipt["cash_trade"]["source_trade_cost_total"] == "0.65"
    assert receipt["cash_trade"]["source_borrow_cost_total"] == "0.50"
    assert receipt["cash_trade"]["reconciled_net_pnl"] == "1.70"
    assert receipt["cash_trade"]["trade_statistics.average_trade_return"] == (
        "0.01333333333333333333333333333"
    )
    assert receipt["mathematical_sanity"] == {
        "borrow_term_changes_reconciliation": True,
        "sample_and_population_sd_differ": True,
        "toy_order_weighting_is_order_sensitive": True,
        "nav_level_mean_changes_under_scaling": True,
    }


def test_catalog_has_75_fields_and_known_v1_unavailable_subset():
    catalog = set(_catalog())
    assert len(catalog) == 75
    assert V1_UNAVAILABLE_CONTRACT_FIELDS < catalog


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_saved_daily_distribution_cagr_and_drawdowns_match_decimal_oracle(tmp_path):
    returns = [D(value) for value in ["0.10", "-0.20", "0.25", "-0.10", "0.05", "-0.15"]]
    registry, run_id = _run_single_source(tmp_path, returns)
    manifest = read_role(registry, run_id, "composition_manifest")
    curve = read_role(registry, run_id, "composition_equity")
    expected_nav = ORACLE.nav_from_returns(returns)
    assert curve["equity"].to_pylist() == pytest.approx([float(v) for v in expected_nav], abs=1e-9)
    times = curve["time_ms"].to_pylist()
    expected = ORACLE.performance_summary(expected_nav, times, D(365))
    keys = {
        "total_return",
        "cagr",
        "annualized_std",
        "annualized_downside_risk",
        "average_drawdown",
        "recovery_factor",
        "sharpe",
        "sortino",
        "calmar",
        "max_drawdown",
        "periods_per_year",
        "elapsed_years",
        "var_95",
        "var_99",
        "cvar_95",
        "cvar_99",
        "skewness",
        "kurtosis",
        "max_drawdown_duration_days",
        "max_drawdown_duration_periods",
        "return_sample_count",
        "profitable_period_ratio",
        "downside_risk_mar_zero",
        "annualized_downside_risk_mar_zero",
        "sortino_mar_zero",
        "sharpe_effective_rf",
        "average_underwater_drawdown",
        "average_episode_drawdown",
    }
    receipt_path = tmp_path / "actual_metric_comparison_receipts.jsonl"
    manifest_path = _manifest_path(registry, run_id)
    input_contract = {"returns": [format(value, "f") for value in returns], "seconds": 86400}
    test_node = "test_saved_daily_distribution_cagr_and_drawdowns_match_decimal_oracle"
    sample_counts = {
        "valuations": 7, "return_intervals": 6, "drawdown_episodes": 2,
        "underwater_valuations": 4,
    }
    for key in keys:
        metric_id = f"metrics.{key}"
        _assert_actual_metric(
            receipt_path=receipt_path, manifest=manifest, manifest_path=manifest_path,
            metric_id=metric_id, expected=expected[key],
            expected_sample_count=sample_counts[_catalog()[metric_id]["sample_basis"]], abs_tol=1e-10,
            fixture="distribution_daily", input_contract=input_contract, test_node=test_node,
        )
    for metric_id in V1_UNAVAILABLE_CONTRACT_FIELDS:
        _assert_actual_metric(
            receipt_path=receipt_path, manifest=manifest, manifest_path=manifest_path,
            metric_id=metric_id, expected=None, expected_unavailable_reason="benchmark_not_selected",
            expected_sample_count=0,
            fixture="distribution_daily", input_contract=input_contract, test_node=test_node,
        )

    original = deepcopy(manifest)
    mutant = deepcopy(manifest)
    mutant["metrics"]["annualized_std"]["value"] = float(
        ORACLE.population_std(returns) * ORACLE.decimal(365).sqrt()
    )
    with pytest.raises(AssertionError, match="metrics.annualized_std"):
        _assert_actual_metric(
            receipt_path=receipt_path, manifest=mutant, manifest_path=manifest_path,
            metric_id="metrics.annualized_std", expected=expected["annualized_std"],
            expected_sample_count=6, abs_tol=1e-10, fixture="distribution_daily_wrong_population_n_mutant",
            input_contract=input_contract, test_node=test_node, emit=False,
        )
    assert manifest == original
    _record_sensitivity(
        tmp_path / "harness_sensitivity_distribution.json",
        test_node=test_node,
        detections={"wrong_population_n": "AssertionError: metrics.annualized_std"},
    )


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_daily_calendar_month_buckets_use_end_label_and_compound(tmp_path):
    returns = [D("0.01") if index % 3 else D("-0.02") for index in range(40)]
    registry, run_id = _run_single_source(tmp_path, returns)
    curve = read_role(registry, run_id, "composition_equity")
    nav = ORACLE.nav_from_returns(returns)
    expected_rows = ORACLE.calendar_month_returns(nav, curve["time_ms"].to_pylist())
    assert expected_rows is not None and len(expected_rows) == 2
    actual = read_role(registry, run_id, "composition_calendar").to_pylist()
    actual_months = [row for row in actual if row["kind"] == "monthly"]
    assert [row["period"] for row in actual_months] == [row["period"] for row in expected_rows]
    assert [row["interval_count"] for row in actual_months] == [row["interval_count"] for row in expected_rows]
    assert [row["net_return"] for row in actual_months] == pytest.approx(
        [float(row["net_return"]) for row in expected_rows], abs=1e-12
    )
    month_returns = [row["net_return"] for row in expected_rows]
    manifest = read_role(registry, run_id, "composition_manifest")
    receipt_path = tmp_path / "actual_metric_comparison_receipts.jsonl"
    manifest_path = _manifest_path(registry, run_id)
    input_contract = {"returns": [format(value, "f") for value in returns], "seconds": 86400}
    expected_metrics = {
        "metrics.best_month": max(month_returns),
        "metrics.worst_month": min(month_returns),
        "metrics.positive_month_ratio": D(sum(value > 0 for value in month_returns)) / D(len(month_returns)),
    }
    for metric_id, expected_value in expected_metrics.items():
        _assert_actual_metric(
            receipt_path=receipt_path, manifest=manifest, manifest_path=manifest_path,
            metric_id=metric_id, expected=expected_value, expected_sample_count=2,
            fixture="calendar_daily",
            input_contract=input_contract, test_node="test_daily_calendar_month_buckets_use_end_label_and_compound",
        )


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_one_return_preserves_explicit_small_sample_and_zero_variance_reasons(tmp_path):
    registry, run_id = _run_single_source(tmp_path, [D(0)])
    metrics = read_role(registry, run_id, "composition_manifest")["metrics"]
    assert metrics["annualized_std"] == {
        "value": None,
        "unavailable_reason": "insufficient_observations",
    }
    assert metrics["skewness"] == {"value": None, "unavailable_reason": "zero_variance"}
    assert metrics["kurtosis"] == {"value": None, "unavailable_reason": "zero_variance"}
    assert metrics["sharpe_effective_rf"] == {
        "value": None,
        "unavailable_reason": "zero_variance_or_nonfinite_excess_returns",
    }


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_all_75_definition_metadata_and_fixture_sample_counts_are_exact(tmp_path):
    returns = [D(value) for value in ["0.10", "-0.20", "0.25", "-0.10", "0.05", "-0.15"]]
    registry, run_id = _run_single_source(tmp_path, returns)
    manifest = read_role(registry, run_id, "composition_manifest")
    catalog = _catalog()
    definitions = manifest["metric_definitions"]
    assert set(definitions) == set(catalog)
    expected_counts_by_sample_basis = {
        "valuations": 7,
        "return_intervals": 6,
        "drawdown_episodes": 2,
        "underwater_valuations": 4,
        "calendar_month_buckets": 1,
        "unavailable_benchmark": 0,
        "scheduled_rebalances": 0,
        "active_rebalances": 0,
        "attributed_closed_cycles": 1,
        "attributed_boundary_cycles": 0,
        "attributed_open_cycles": 0,
        "attributed_winning_cycles": 0,
        "attributed_losing_cycles": 1,
        "attributed_all_cycles": 1,
        "source_closed_cycles": 1,
        "source_winning_cycles": 0,
        "source_losing_cycles": 1,
    }
    for metric_id, definition in definitions.items():
        contract = catalog[metric_id]
        assert definition["basis"] == contract["basis"]
        assert definition["unit"] == contract["unit"]
        assert definition["sample_basis"] == contract["sample_basis"]
        assert definition["sample_count"] == expected_counts_by_sample_basis[definition["sample_basis"]]


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_actual_cost_stack_has_nonzero_source_trade_borrow_and_outer_fees(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    original = saved_pipeline.run_timeline_accounting_via_cli

    def costed_short_source(payload):
        payload = json.loads(json.dumps(payload))
        payload["config"].update(
            cost_rate=0.01,
            allow_short=True,
            short_borrow_rate_annual=0.365,
            borrow_day_count=365,
            simulated_account={
                "account_type": "margin",
                "leverage_limit": 2.0,
                "initial_margin_ratio": 0.5,
                "maintenance_margin_ratio": 0.25,
                "allow_short_borrow": True,
                "settlement_days": 0,
            },
        )
        for index, checkpoint in enumerate(payload["checkpoints"]):
            checkpoint["actions"] = (
                [{"action": "set_target_weights", "target_weights": {"A": -0.5}}]
                if index == 0
                else ([{"action": "set_target_weights", "target_weights": {"A": 0.0}}] if index == len(payload["checkpoints"]) - 1 else [])
            )
        return original(payload)

    monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", costed_short_source)
    save_source(registry, "costed-short", [0.0, 0.0, 0.0, 0.0], seconds=86400)
    monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", original)
    save_source(registry, "flat-source", [0.0, 0.1, 0.0, 0.0], seconds=86400)
    job = job_for(registry, ["costed-short", "flat-source"])
    job["config"].update(
        mode="periodic", rebalance_schedule="every_observation", rebalance_fee_bps=100
    )
    result = CompositionService(registry).run(job, lambda *_: None)
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    cash = manifest["cash_attribution"]
    expected = ORACLE.fixed_cost_stack_oracle()
    receipt_path = tmp_path / "actual_metric_comparison_receipts.jsonl"
    manifest_path = _manifest_path(registry, result["run_id"])
    input_contract = {"fixture": "costed_short_plus_flat", "job": job}
    test_node = "test_actual_cost_stack_has_nonzero_source_trade_borrow_and_outer_fees"
    expected_counts = {
        "cash_attribution.source_trade_cost_total": 2,
        "cash_attribution.source_borrow_cost_total": 2,
        "cash_attribution.closed_net_pnl": 2,
        "cash_attribution.gross_profit": 1,
        "cash_attribution.gross_loss": 1,
        "cash_attribution.win_rate": 2,
        "cash_attribution.average_profit": 1,
        "cash_attribution.average_loss": 1,
        "cash_attribution.profit_factor": 2,
        "cash_attribution.payoff_ratio": 2,
        "cash_attribution.reconciled_net_pnl": 2,
        "cash_attribution.winning_closed_count": 2,
        "cash_attribution.losing_closed_count": 2,
        "trade_statistics.win_rate": 2,
        "trade_statistics.average_trade_return": 2,
        "trade_statistics.average_winning_trade_return": 1,
        "trade_statistics.average_losing_trade_return": 1,
        "trade_statistics.capital_weighted_profit_factor": 2,
        "metrics.scheduled_rebalances": 2,
        "metrics.rebalance_count": 2,
        "metrics.total_turnover": 2,
        "metrics.avg_turnover": 2,
        "metrics.avg_scheduled_turnover": 2,
    }
    def prove(metric_id, expected_value, abs_tol=1e-12):
        return _assert_actual_metric(
            receipt_path=receipt_path, manifest=manifest, manifest_path=manifest_path,
            metric_id=metric_id, expected=expected_value,
            expected_sample_count=expected_counts[metric_id], abs_tol=abs_tol,
            fixture="cost_stack", input_contract=input_contract, test_node=test_node,
        )
    prove("cash_attribution.source_trade_cost_total", expected["source_trade_cost_total"])
    prove("cash_attribution.source_borrow_cost_total", expected["source_borrow_cost_total"])
    assert cash["outer_rebalance_fees"] == pytest.approx(
        float(expected["outer_rebalance_fees"]), abs=1e-12
    )
    for key in [
        "closed_net_pnl", "gross_profit", "gross_loss", "win_rate",
        "average_profit", "average_loss", "profit_factor", "payoff_ratio",
        "reconciled_net_pnl",
    ]:
        prove(f"cash_attribution.{key}", expected[key], abs_tol=1e-10)
    for key in [
        "win_rate", "average_trade_return", "average_winning_trade_return",
        "average_losing_trade_return",
    ]:
        prove(f"trade_statistics.{key}", expected[f"trade_statistics.{key}"])
    prove("trade_statistics.capital_weighted_profit_factor", expected["profit_factor"], abs_tol=1e-10)
    for key in ["scheduled_rebalances", "rebalance_count", "total_turnover", "avg_turnover", "avg_scheduled_turnover"]:
        prove(f"metrics.{key}", expected[key])
    prove("cash_attribution.winning_closed_count", D(1))
    prove("cash_attribution.losing_closed_count", D(1))
    expected_reconciled = (
        cash["closed_net_pnl"]["value"]
        + cash["boundary_closed_net_pnl"]["value"]
        + cash["open_cycle_net_pnl"]["value"]
        - cash["outer_rebalance_fees"]
    )
    assert cash["reconciled_net_pnl"]["value"] == pytest.approx(expected_reconciled, abs=1e-10)
    curve = read_role(registry, result["run_id"], "composition_equity")
    assert cash["reconciled_net_pnl"]["value"] == pytest.approx(
        curve["equity"][-1].as_py() - curve["equity"][0].as_py(), abs=1e-10
    )
    original = deepcopy(manifest)
    detections = {}
    for name, mutated_value in {
        "omitted_borrow": D(0),
        "double_borrow": expected["source_borrow_cost_total"] * D(2),
    }.items():
        mutant = deepcopy(manifest)
        mutant["cash_attribution"]["source_borrow_cost_total"]["value"] = float(mutated_value)
        with pytest.raises(AssertionError, match="cash_attribution.source_borrow_cost_total"):
            _assert_actual_metric(
                receipt_path=receipt_path, manifest=mutant, manifest_path=manifest_path,
                metric_id="cash_attribution.source_borrow_cost_total",
                expected=expected["source_borrow_cost_total"], expected_sample_count=2,
                fixture=f"cost_stack_{name}_mutant",
                input_contract=input_contract, test_node=test_node, emit=False,
            )
        detections[name] = "AssertionError: cash_attribution.source_borrow_cost_total"
    assert manifest == original
    _record_sensitivity(tmp_path / "harness_sensitivity_cost.json", test_node=test_node, detections=detections)
    print(json.dumps({"run_id": result["run_id"], "cash": cash, "expected": ORACLE.serializable(expected)}, sort_keys=True))


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_scheduled_zero_turnover_keeps_active_denominator_unavailable(tmp_path):
    registry = AppRegistry(tmp_path)
    save_source(registry, "zero-a", [0.0, 0.0, 0.0, 0.0], seconds=86400)
    save_source(registry, "zero-b", [0.0, 0.0, 0.0, 0.0], seconds=86400)
    job = job_for(registry, ["zero-a", "zero-b"])
    job["config"].update(mode="periodic", rebalance_schedule="every_observation", rebalance_fee_bps=0)
    result = CompositionService(registry).run(job, lambda *_: None)
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    zero_expected = {
        "scheduled_rebalances": (D(2), 2), "rebalance_count": (D(0), 0),
        "total_turnover": (D(0), 2), "avg_scheduled_turnover": (D(0), 2),
    }
    for key, (expected_value, expected_count) in zero_expected.items():
        _assert_actual_metric(
            receipt_path=tmp_path / "actual_metric_comparison_receipts.jsonl",
            manifest=manifest, manifest_path=_manifest_path(registry, result["run_id"]),
            metric_id=f"metrics.{key}", expected=expected_value,
            expected_sample_count=expected_count, fixture="zero_turnover",
            input_contract={"fixture": "zero_turnover", "job": job},
            test_node="test_scheduled_zero_turnover_keeps_active_denominator_unavailable",
        )
    _assert_actual_metric(
        receipt_path=tmp_path / "actual_metric_comparison_receipts.jsonl",
        manifest=manifest, manifest_path=_manifest_path(registry, result["run_id"]),
        metric_id="metrics.avg_turnover", expected=None,
        expected_unavailable_reason="no_active_rebalances", expected_sample_count=0, fixture="zero_turnover",
        input_contract={"fixture": "zero_turnover", "job": job},
        test_node="test_scheduled_zero_turnover_keeps_active_denominator_unavailable",
    )


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_varying_two_source_exposure_and_overlapping_asset_weights_match_oracle(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    original = saved_pipeline.run_timeline_accounting_via_cli

    def save_weight_path(run_id, weights):
        def weighted_source(payload):
            payload = json.loads(json.dumps(payload))
            if any(weight < 0 for weight in weights):
                payload["config"].update(
                    allow_short=True,
                    simulated_account={
                        "account_type": "margin", "leverage_limit": 2.0,
                        "initial_margin_ratio": 0.5, "maintenance_margin_ratio": 0.25,
                        "allow_short_borrow": True, "settlement_days": 0,
                    },
                )
            for checkpoint, weight in zip(payload["checkpoints"], weights):
                checkpoint["actions"] = [{"action": "set_target_weights", "target_weights": {"A": weight}}]
            return original(payload)

        monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", weighted_source)
        save_source(registry, run_id, [0.0, 0.0, 0.0, 0.0], seconds=86400)
        monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", original)

    save_weight_path("varying-long", [0.6, 0.2, 0.8, 0.0])
    save_weight_path("varying-short", [-0.4, -0.7, -0.1, 0.0])
    result = CompositionService(registry).run(job_for(registry, ["varying-long", "varying-short"]), lambda *_: None)
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    expected = ORACLE.exposure_fixture_oracle()
    for key, value in expected.items():
        _assert_actual_metric(
            receipt_path=tmp_path / "actual_metric_comparison_receipts.jsonl",
            manifest=manifest, manifest_path=_manifest_path(registry, result["run_id"]),
            metric_id=f"metrics.{key}", expected=value,
            expected_sample_count=(3 if key.startswith("time_weighted_") else 4),
            fixture="varying_exposure",
            input_contract={"long": [0.6, 0.2, 0.8, 0.0], "short": [-0.4, -0.7, -0.1, 0.0]},
            test_node="test_varying_two_source_exposure_and_overlapping_asset_weights_match_oracle",
        )


@RUST_SKIP
@pytest.mark.usefixtures("reviewed_runtime")
def test_actual_boundary_open_and_flat_cycles_match_independent_expected(tmp_path, monkeypatch):
    registry = AppRegistry(tmp_path)
    original = saved_pipeline.run_timeline_accounting_via_cli

    def boundary_and_open_source(payload):
        payload = json.loads(json.dumps(payload))
        payload["config"].update(
            allow_short=True,
            simulated_account={
                "account_type": "margin", "leverage_limit": 2.0,
                "initial_margin_ratio": 0.5, "maintenance_margin_ratio": 0.25,
                "allow_short_borrow": True, "settlement_days": 0,
            },
        )
        for index, checkpoint in enumerate(payload["checkpoints"]):
            checkpoint["actions"] = (
                [{"action": "set_target_weights", "target_weights": {"A": 1.0}}] if index == 0
                else [{"action": "set_target_weights", "target_weights": {"A": -0.5}}] if index == 2
                else [{"action": "set_target_weights", "target_weights": {"A": 0.0}}]
                if index == len(payload["checkpoints"]) - 1 else []
            )
        return original(payload)

    monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", boundary_and_open_source)
    save_source(registry, "boundary-open", [0.0, 0.0, 0.1, -0.2, 0.0, 0.0], seconds=3600)
    monkeypatch.setattr(saved_pipeline, "run_timeline_accounting_via_cli", original)
    save_source(registry, "flat-window", [0.0, 0.0], seconds=7200)
    job = job_for(registry, ["boundary-open", "flat-window"])
    result = CompositionService(registry).run(job, lambda *_: None)
    manifest = read_role(registry, result["run_id"], "composition_manifest")
    source_units_at_window_start = D(50) / D(100)
    boundary_source_pnl = D(100) * D("0.1")
    source_nav_at_reversal = D(100) + boundary_source_pnl
    open_short_source_pnl = source_nav_at_reversal * D("0.5") * D("0.2")
    expected = {
        "cash_attribution.boundary_closed_net_pnl": boundary_source_pnl * source_units_at_window_start,
        "cash_attribution.open_cycle_net_pnl": open_short_source_pnl * source_units_at_window_start,
        "cash_attribution.winning_closed_count": D(0),
        "cash_attribution.losing_closed_count": D(0),
        "cash_attribution.flat_closed_count": D(1),
        "cash_attribution.average_net_pnl": D(0),
    }
    expected_counts = {
        "cash_attribution.boundary_closed_net_pnl": 1,
        "cash_attribution.open_cycle_net_pnl": 1,
        "cash_attribution.winning_closed_count": 1,
        "cash_attribution.losing_closed_count": 1,
        "cash_attribution.flat_closed_count": 1,
        "cash_attribution.average_net_pnl": 1,
    }
    for metric_id, expected_value in expected.items():
        _assert_actual_metric(
            receipt_path=tmp_path / "actual_metric_comparison_receipts.jsonl",
            manifest=manifest, manifest_path=_manifest_path(registry, result["run_id"]),
            metric_id=metric_id, expected=expected_value,
            expected_sample_count=expected_counts[metric_id], abs_tol=1e-12,
            fixture="boundary_open_flat_actual_rust",
            input_contract={
                "boundary_open_returns": [0.0, 0.0, 0.1, -0.2, 0.0, 0.0],
                "boundary_open_seconds": 3600, "flat_returns": [0.0, 0.0],
                "flat_seconds": 7200, "job": job,
            },
            test_node="test_actual_boundary_open_and_flat_cycles_match_independent_expected",
        )


@RUST_SKIP
def test_runtime_identity_is_acceptance_parameterized(reviewed_runtime):
    if EXPECTED_RUNTIME_SHA256 is not None:
        assert RUNTIME_PATH.is_file(), f"acceptance runtime missing: {RUNTIME_PATH}"
        assert sha256(RUNTIME_PATH.read_bytes()).hexdigest() == EXPECTED_RUNTIME_SHA256
    elif not RUNTIME_PATH.is_file():
        pytest.skip("configured Rust engine_service_cli is absent and no acceptance hash was supplied")
    else:
        assert len(sha256(RUNTIME_PATH.read_bytes()).hexdigest()) == 64
