"""Pure independent expected fixtures for Phase 23-A/B; no product SUT execution."""

from __future__ import annotations

from copy import deepcopy
from decimal import Decimal
from hashlib import sha256
import json

import pytest

from tests.support.independent_analysis_oracle import (
    normalize_saved_window,
    phase23_cases,
    typed_fixture_manifest,
)


D = Decimal


def test_typed_manifest_matches_the_einstein_analysis_api_surface() -> None:
    manifest = typed_fixture_manifest()
    assert manifest["request_schema"] == "strategy_composition_job.v2"
    assert manifest["analysis_calculation_schema"] == "strategy_composition_analysis.v2"
    assert manifest["analysis_result_ref_schema"] == "strategy_composition_analysis_bundle_ref.v2"
    assert manifest["analysis_interval"] == "(first_effective_time,last_effective_time]"
    assert manifest["case_ids"] == [
        "A1", "A2", "A2L", "A2F", "A2V2", "A3", "A4",
        "B1", "B1S", "B2", "B3", "B4",
    ]


def test_saved_window_expected_values_come_from_carried_state_and_post_first_costs() -> None:
    cases = phase23_cases()
    raw_parent = deepcopy(cases["A1"]["raw_input"])
    raw_before = sha256(json.dumps(raw_parent, sort_keys=True).encode()).hexdigest()
    normalized = normalize_saved_window(raw_parent)
    raw_after = sha256(json.dumps(raw_parent, sort_keys=True).encode()).hexdigest()
    assert raw_after == raw_before
    assert normalized["initial_saved_equity"] == D(250)
    assert normalized["normalized_initial_nav"] == D(100)
    assert normalized["monetary_scale"] == D("0.4")
    assert normalized["monetary_unit"] == "index_units"
    assert normalized["normalized_nav"] == [D(100), D(97), D("105.7")]
    assert normalized["scaled_carried_sleeve_value"] == D(60)
    assert normalized["scaled_transfer"] == D(5)
    assert normalized["excluded_first_row_fee_raw"] == D("2.5")
    assert normalized["excluded_first_row_fee_scaled"] == D("1.00")
    assert normalized["included_first_row_fee"] == normalized["synthetic_entry_fee"] == D(0)
    assert normalized["scaled_cash_reconciliation"] == D("5.7")
    assert normalized["normalized_nav_delta"] == D("5.7")
    assert normalized["reconciles"] is True

    a1 = cases["A1"]["independent_expected"]
    assert a1["opening_state"] == "carried"
    assert a1["initial_saved_equity"] == "250"
    assert a1["normalized_initial_nav"] == "100"
    assert a1["monetary_scale"] == "0.4"
    assert a1["monetary_unit"] == "index_units"
    assert a1["source_trade_cost_total"] == "0.500"
    assert a1["source_borrow_cost_total"] == "0.300"
    assert a1["boundary_closed_net_pnl"] == "2.700"
    assert a1["open_cycle_net_pnl"] == "3.500"
    assert a1["reconciled_change"] == a1["normalized_nav_delta"] == "5.700"
    assert a1["max_drawdown"] == "-0.03"
    assert a1["carried_pre_window_nav_raw"] == "275"
    assert a1["carried_pre_window_nav_normalized"] == "110.0"

    a2l = cases["A2L"]["independent_expected"]
    assert a2l["held_units"] == "0.5"
    assert a2l["scaled_gross"] == "5.0"
    assert a2l["scaled_trade"] == "0.5"
    assert a2l["scaled_borrow"] == "0.25"
    assert a2l["scaled_net"] == "4.25"
    assert a2l["allocation_rerun"] is False
    assert a2l["reconciles"] is True


def test_saved_v2_boundary_open_borrow_and_trade_denominators_are_explicit() -> None:
    cases = phase23_cases()
    a2v2 = cases["A2V2"]["independent_expected"]
    assert a2v2 == {
        "monetary_scale": "0.4",
        "unit": "index_units",
        "source_gross_total": "7",
        "source_trade_cost_total": "0.5",
        "source_borrow_cost_total": "0.3",
        "boundary_closed_net_pnl": "2.7",
        "open_cycle_net_pnl": "3.5",
        "net_total": "6.2",
    }
    a4 = cases["A4"]["independent_expected"]
    assert a4["boundary_entry_policy"] == "entry_time_ms <= first_effective_time_ms"
    assert a4["boundary_excluded_count"] == "2"
    assert a4["equal_first_is_boundary"] is True
    assert a4["complete_count"] == "2"
    assert a4["funded_win_rate"] == a4["source_win_rate"] == "0.5"
    assert a4["funded_win_rate_definition_key"] == "analysis_cash_attribution.win_rate"
    assert a4["funded_win_rate_sample_basis"] == "attributed_closed_cycles"
    assert a4["source_win_rate_definition_key"] == "analysis_trade_statistics.win_rate"
    assert a4["source_win_rate_sample_basis"] == "source_closed_cycles"
    assert a4["boundary_closed_net_pnl"] == "3.9"
    assert a4["boundary_trade_cost"] == "0.3"
    assert a4["boundary_borrow_cost"] == "0.15"
    assert a4["cost_total_sample_basis"] == "attributed_all_cycles"
    assert cases["A2F"]["independent_expected"]["inferred_zero"] is False


def test_empty_one_point_and_reconfigure_contract_expectations_are_typed() -> None:
    cases = phase23_cases()
    assert cases["A3"]["independent_expected"] == {
        "empty_error_code": "analysis_window_insufficient",
        "one_point_return_sample_count": "0",
        "one_point_metric_reason": "no_return_observations",
    }
    a2 = cases["A2"]["independent_expected"]
    assert a2["identity_relation"] == "new_distinct_run"
    assert a2["initial_allocation_fee_policy"] == "no_initial_allocation_fee"
    assert a2["initial_fee"] == a2["source_cost_rededuction"] == "0"
    assert a2["final_change"] == "1.75"


def test_passive_benchmark_rf_mar_and_relative_metrics_are_fixed_decimal() -> None:
    expected = phase23_cases()["B1"]["independent_expected"]
    assert expected["benchmark_total_return"] == "0.04"
    assert expected["portfolio_total_return"] == "0.05"
    assert expected["excess_return"] == "0.01"
    assert expected["paired_interval_count"] == "3"
    assert expected["paired_elapsed_years"] == str(D(3) / D(365))
    assert D(expected["beta"]) == pytest.approx(D("3.596468886014446410381353668"), rel=D("1e-25"))
    assert D(expected["downside_risk_mar_configured"]) > 0
    assert D(expected["information_ratio_period"]) != D(expected["information_ratio_annualized"])


def test_strategy_label_stale_gap_variance_and_currency_fail_closed() -> None:
    cases = phase23_cases()
    b1s = cases["B1S"]["independent_expected"]
    assert b1s["label"] == "strategy_comparator"
    assert b1s["bah_fields"] is None
    assert b1s["bah_unavailable_reason"] == "not_passive_benchmark"
    assert cases["B2"]["independent_expected"] == {
        "selected_observation": None,
        "paired_interval_count": "0",
        "reason": "benchmark_stale_or_outside_coverage",
        "lookahead_used": False,
    }
    b3 = cases["B3"]["independent_expected"]
    assert b3["contiguous"] is False
    assert b3["benchmark_total_return"] is None
    assert b3["beta_reason"] == "zero_benchmark_variance"
    assert b3["annualized_reason"] == "benchmark_noncontiguous_intervals"
    assert cases["B4"]["independent_expected"]["error_code"] == "composition_currency_not_comparable"


def test_all_fixture_hashes_are_stable_shape_and_unique() -> None:
    cases = phase23_cases()
    hashes = [case["fixture_sha256"] for case in cases.values()]
    assert all(len(value) == 64 for value in hashes)
    assert len(set(hashes)) == len(hashes)

def test_every_saved_interval_reconciles_independently() -> None:
    raw = phase23_cases()["A1"]["raw_input"]
    times, equity = raw["window_rows_ms"], list(map(D, raw["equity"]))
    for left, right, before, after in zip(times, times[1:], equity, equity[1:]):
        net = sum((D(row["net"]) for row in raw["flows"] if left < row["time_ms"] <= right), D(0))
        fee = D(raw["outer_fee"]) if left < raw["outer_fee_posted_ms"] <= right else D(0)
        assert net - fee == after - before, f"raw interval ({left},{right}]"


def test_exact_boundary_is_classified_from_timestamps() -> None:
    from tests.support.independent_analysis_oracle import analysis_trade_scope

    first, last = 1000, 2000
    assert analysis_trade_scope(999, 1500, first, last) == "boundary_closed"
    assert analysis_trade_scope(1000, 1500, first, last) == "boundary_closed"
    assert analysis_trade_scope(1001, 1500, first, last) == "closed"
    assert analysis_trade_scope(999, None, first, last) == "open_at_end"
    assert analysis_trade_scope(1001, 2001, first, last) == "open_at_end"


def test_normalizer_rejects_aggregate_only_reconciliation() -> None:
    raw = deepcopy(phase23_cases()["A1"]["raw_input"])
    raw["equity"][1] = "240"
    with pytest.raises(AssertionError, match="interval"):
        normalize_saved_window(raw)

@pytest.mark.parametrize("window_mode", ["normal", "equal_present", "equal_absent"])
def test_actual_saved_analysis_via_admission_rpc(monkeypatch, tmp_path, window_mode) -> None:
    """Opt-in real SUT adapter. No acceptance packet means no engine execution.

    Packet paths resolve relative to the packet, never to a personal workspace.
    Requires a prepared canonical parent, frozen definitions, and reviewed hash.
    This adapter does not claim to generate those fixtures or certify every case.
    """
    import os
    from pathlib import Path

    packet_name = os.environ.get("LO2CIN4BT_ANALYSIS_ORACLE_PACKET")
    if not packet_name:
        pytest.skip("current23 engine gate: explicit reviewed acceptance packet required")
    expected_hash = os.environ.get("LO2CIN4BT_ACCEPTANCE_EXPECTED_RUNTIME_SHA256")
    assert expected_hash and len(expected_hash) == 64, "PM runtime SHA256 required; must not skip"
    packet_path = Path(packet_name).resolve(strict=True)
    packet = json.loads(packet_path.read_text(encoding="utf-8"))
    assert packet["schema_version"] == "independent_analysis_rpc_packet.v1"
    assert packet["runtime_sha256"] == expected_hash

    def bound_file(record):
        relative = Path(record["file"])
        assert not relative.is_absolute(), "packet file references must be relative"
        path = (packet_path.parent / relative).resolve(strict=True)
        assert sha256(path.read_bytes()).hexdigest() == record["sha256"], str(relative)
        return path

    import runtime_transport.rust_core_bridge as bridge
    from runtime_transport.engine_service_client import EngineServiceClient
    from app.runtime.composition_saved_results import SavedCompositionResults
    from app.runtime.composition_service import CompositionService
    from app.runtime.registry import AppRegistry

    binary = bridge._rust_target_root() / "release" / (
        "engine_service_cli.exe" if os.name == "nt" else "engine_service_cli"
    )

    def check_runtime():
        assert binary.is_file(), "reviewed prebuilt runtime missing"
        assert sha256(binary.read_bytes()).hexdigest() == expected_hash, "runtime identity changed"

    check_runtime()
    definitions = json.loads(bound_file(packet["approved_definitions"]).read_text())
    # Hash-bind original fixed inputs; expected numbers always come from this helper.
    fixed = json.loads(bound_file(packet["fixed_fixture"]).read_text())
    case = phase23_cases()[packet["case_id"]]
    assert fixed == case, "fixed fixture differs from independent raw arithmetic"
    job = json.loads(bound_file(packet["job"]).read_text())
    assert job["execution_mode"] == "analyze_saved"
    if window_mode != "normal":
        assert packet["case_id"] == "A1", "equal-range cases require A1 saved UTC grid"
        saved_times = case["raw_input"]["window_rows_ms"]
        # Use a real saved row or a millisecond strictly between known adjacent rows.
        timestamp = saved_times[1] if window_mode == "equal_present" else saved_times[0] + 1
        assert (timestamp in saved_times) == (window_mode == "equal_present")
        job["analysis_window"] = {"start_time_ms": timestamp, "end_time_ms": timestamp}
    root = Path(packet["isolated_repo_root"])
    assert not root.is_absolute(), "isolated root must be packet-relative"
    registry = AppRegistry((packet_path.parent / root).resolve(strict=True))
    saved = SavedCompositionResults(registry)
    parent_id = job["saved_composition_identity"]["run_id"]
    parent_files = [bound_file(record) for record in packet["parent_files"]]
    assert parent_files, "immutable parent file inventory required"
    before = {str(path): sha256(path.read_bytes()).hexdigest() for path in parent_files}
    _, parent_manifest, _ = saved._parent(parent_id)
    legacy_definitions = deepcopy(parent_manifest["metric_definitions"])

    def binary_only(path, crate_name):
        assert Path(path).resolve() == binary.resolve(), crate_name
        check_runtime()
        return [str(binary)]

    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", binary)
    monkeypatch.setattr(bridge, "_rust_bin_command", binary_only)
    # Retain product freshness/capability checks. A stale binary fails closed.
    client = EngineServiceClient(bridge._spawn_engine_service_process, availability_check=lambda: binary.is_file())
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    receipts = []
    try:
        if window_mode == "equal_absent":
            from app.runtime.composition_saved_results import SavedCompositionError
            with pytest.raises(SavedCompositionError) as raised:
                saved.admit(job)
            assert raised.value.code == "analysis_window_insufficient"
            assert before == {str(path): sha256(path.read_bytes()).hexdigest() for path in parent_files}
            return
        descriptor = saved.admit(job)  # Actual admission: no fake descriptors or mocked result.
        if window_mode == "equal_present":
            assert descriptor["effective_window"] == job["analysis_window"]
        check_runtime()
        result = CompositionService(registry).run(job, lambda *_: None)
        assert result["status"] == "completed"
        package = registry.result_packages.load_committed(result["run_id"])
        record = next(row for row in package["artifacts"] if row["artifact_type"] == "composition_analysis_manifest")
        manifest_path = registry.result_packages.app_root / record["relative_path"]
        actual = json.loads(manifest_path.read_text())
        assert actual["boundary_trade_policy"] == "entry_time_strictly_after_first_effective_row.v1"
        for metric_id, approved in definitions.items():
            assert actual["metric_definitions"][metric_id] == approved, metric_id
            if metric_id in legacy_definitions:
                assert approved == legacy_definitions[metric_id], "legacy definition silently overwritten"
        assert definitions, "frozen definition set must not be empty"
        expected = case["independent_expected"]
        mappings = {
            "A1": {
                "normalization.initial_saved_equity": "initial_saved_equity",
                "normalization.normalized_initial_nav": "normalized_initial_nav",
                "normalization.monetary_scale": "monetary_scale",
                "analysis_cash_attribution.source_trade_cost_total.value": "source_trade_cost_total",
                "analysis_cash_attribution.source_borrow_cost_total.value": "source_borrow_cost_total",
                "analysis_cash_attribution.boundary_closed_net_pnl.value": "boundary_closed_net_pnl",
                "analysis_cash_attribution.open_cycle_net_pnl.value": "open_cycle_net_pnl",
            },
            "A4": {
                "analysis_cash_attribution.win_rate.value": "funded_win_rate",
                "analysis_trade_statistics.win_rate.value": "source_win_rate",
                "analysis_trade_statistics.included_count": "complete_count",
                "analysis_trade_statistics.excluded_boundary_count": "boundary_excluded_count",
            },
        }
        assert packet["case_id"] in mappings, "adapter case not implemented"
        selected_mapping = mappings[packet["case_id"]]
        if window_mode == "equal_present":
            assert actual["return_interval_count"] == 0
            risk = actual["metrics"]["annualized_std"]
            assert risk["value"] is None
            assert risk["sample_count"] == 0
            assert risk["unavailable_reason"] == "no_return_observations"
            assert actual["normalization"]["normalized_initial_nav"] == 100
            selected_mapping = {}
            receipts.append({"field": "metrics.annualized_std", "actual": risk, "expected": {"value": None, "sample_count": 0, "unavailable_reason": "no_return_observations"}})
        for field, expected_key in selected_mapping.items():
            value = actual
            for key in field.split("."):
                value = value[key]
            target = D(expected[expected_key])
            assert value is not None, field
            assert abs(D(str(value)) - target) <= D("1e-10"), field
            if field.endswith(".value"):
                metric_id = field.removesuffix(".value")
                assert metric_id in definitions, "unbound analysis definition"
                dto = actual[metric_id.split(".")[0]][metric_id.split(".")[1]]
                assert dto["unavailable_reason"] is None, metric_id
            receipts.append({"field": field, "actual": value, "expected": str(target), "absolute_tolerance": "1e-10"})
        _, parent_after, _ = saved._parent(parent_id)
        assert parent_after["metric_definitions"] == legacy_definitions
        assert before == {str(path): sha256(path.read_bytes()).hexdigest() for path in parent_files}
        check_runtime()
        with (tmp_path / "actual_analysis_comparisons.json").open("x") as handle:
            json.dump({"runtime_sha256": expected_hash, "packet_sha256": sha256(packet_path.read_bytes()).hexdigest(), "manifest_sha256": sha256(manifest_path.read_bytes()).hexdigest(), "fixture_sha256": case["fixture_sha256"], "comparisons": receipts, "acceptance": "provisional until successful JUnit and source hash binding"}, handle, indent=2)
    finally:
        client.close()
        check_runtime()

@pytest.mark.parametrize("position", ["before", "first", "after"])
def test_flow_outside_open_closed_domain_is_excluded_everywhere(position):
    raw = deepcopy(phase23_cases()["A1"]["raw_input"])
    first, last = raw["window_rows_ms"][0], raw["window_rows_ms"][-1]
    time = {"before": first - 1, "first": first, "after": last + 1}[position]
    raw["flows"].append({"time_ms": time, "scope": "boundary_closed", "gross": "5", "trade": "0.5", "borrow": "0.5", "net": "4"})
    before = deepcopy(raw)
    result = normalize_saved_window(raw)
    assert result["scaled_cash_reconciliation"] == result["normalized_nav_delta"] == D("5.7")
    assert result["reconciles"] is True
    assert all(first < row["time_ms"] <= last for row in result["scaled_flows"])
    assert raw == before


def test_last_timestamp_flow_is_included_and_reconciled():
    raw = deepcopy(phase23_cases()["A1"]["raw_input"])
    raw["flows"].append({"time_ms": raw["window_rows_ms"][-1], "scope": "open_at_end", "gross": "5", "trade": "0.5", "borrow": "0.5", "net": "4"})
    raw["equity"][-1] = "268.25"
    result = normalize_saved_window(raw)
    assert result["scaled_cash_reconciliation"] == result["normalized_nav_delta"] == D("7.3")
    assert result["reconciles"] is True


@pytest.mark.parametrize("position", ["first", "after"])
def test_outer_fee_uses_same_domain_as_intervals(position):
    raw = deepcopy(phase23_cases()["A1"]["raw_input"])
    raw["outer_fee_posted_ms"] = raw["window_rows_ms"][0] if position == "first" else raw["window_rows_ms"][-1] + 1
    raw["equity"][1:] = ["243.75", "265.50"]
    result = normalize_saved_window(raw)
    assert result["scaled_outer_fee"] == 0
    assert result["scaled_cash_reconciliation"] == result["normalized_nav_delta"] == D("6.2")
    assert result["reconciles"] is True


def test_relative_gap_preserves_period_metric_but_forbids_annualization():
    from tests.support.independent_analysis_oracle import relative_metrics
    args = ([D(".02"), D("-.01")], [D(".01"), D(".02")], [86400000, 86400000], D(0))
    gap = relative_metrics(*args, interval_ids=[1, 3])
    contiguous = relative_metrics(*args, interval_ids=[1, 2])
    assert gap["information_ratio_period"] == contiguous["information_ratio_period"]
    assert gap["information_ratio_annualized"] is None
    assert gap["annualized_reason"] == "benchmark_noncontiguous_intervals"
    assert contiguous["information_ratio_annualized"] is not None
    with pytest.raises(TypeError, match="interval_ids"):
        relative_metrics(*args)
    with pytest.raises(ValueError, match="interval"):
        relative_metrics(*args, interval_ids=[1])

def test_strategy_comparator_alpha_has_self_contained_rf_input():
    from tests.support.independent_analysis_oracle import relative_metrics, returns_from_levels
    case = phase23_cases()["B1S"]
    raw = case["raw_input"]
    calculated = relative_metrics(returns_from_levels(map(D, raw["portfolio_levels"])), returns_from_levels(map(D, raw["comparator_levels"])), raw["elapsed_ms"], D(raw["risk_free_rate_annual"]), interval_ids=raw["interval_ids"])
    assert calculated["alpha_period"] == D(case["independent_expected"]["relative_metrics"]["alpha_period"])


def test_endpoint_expiry_and_original_grid_pairing():
    from tests.support.independent_analysis_oracle import paired_grid_returns
    observations = [{"as_of_time_ms": t, "valid_until_time_ms": t, "level": v} for t, v in [(0, "100"), (10, "110"), (30, "121"), (40, "133.1")]]
    result = paired_grid_returns([0, 10, 20, 30, 40], [D(100), D(102), D(103), D(104), D(105)], observations)
    assert result["interval_ids"] == [1, 4]
    assert result["benchmark_returns"] == [D(".1"), D(".1")]
    # Expiry exactly equal to endpoint is included; one millisecond later is not.
    expired = paired_grid_returns([0, 11], [D(100), D(102)], observations[:2])
    assert expired["interval_ids"] == []
    assert result["elapsed_ms"] == [10, 10]


def test_unequal_full_year_intervals_have_hand_annualization():
    from tests.support.independent_analysis_oracle import relative_metrics, configured_mar_metrics
    elapsed = [365 * 86400000, 2 * 365 * 86400000]
    result = relative_metrics([D(".2"), D(".1")], [D(".1"), D(".1")], elapsed, D(".1"), interval_ids=[1, 2])
    assert result["information_ratio_period"] == pytest.approx(D(1) / D(2).sqrt(), rel=D("1e-25"))
    assert result["information_ratio_annualized"] == pytest.approx(D(1) / D(3).sqrt(), rel=D("1e-25"))
    assert result["paired_elapsed_years"] == 3
    mar = configured_mar_metrics([D(0), D(".2")], elapsed, D(".1"))
    assert mar["downside_risk_mar_configured"] == pytest.approx(D(".00505").sqrt(), rel=D("1e-24"))
    assert mar["annualized_downside_risk_mar_configured"] == pytest.approx((D(".0101") / 3).sqrt(), rel=D("1e-24"))

def test_actual_generated_parent_source_order_and_nav_scale(tmp_path, monkeypatch):
    """Three real kernel/composer/analysis runs; fixed raw returns are the oracle."""
    import os
    from pathlib import Path
    import runtime_transport.rust_core_bridge as bridge
    import tests.test_composition_saved_pipeline as pipeline
    from app.runtime.registry import AppRegistry
    from app.runtime.composition_service import CompositionService
    from app.runtime.composition_saved_results import SavedCompositionResults, SavedCompositionError
    from runtime_transport.engine_service_client import EngineServiceClient

    expected_hash = os.getenv("LO2CIN4BT_ACCEPTANCE_EXPECTED_RUNTIME_SHA256")
    if not expected_hash:
        pytest.skip("explicit reviewed runtime hash required for current23 actual runs")
    binary = bridge._rust_target_root() / "release" / ("engine_service_cli.exe" if os.name == "nt" else "engine_service_cli")
    def guard():
        assert binary.is_file()
        assert sha256(binary.read_bytes()).hexdigest() == expected_hash
    def command(path, name, *, args=None):
        guard()
        assert Path(path).resolve() == binary.resolve(), name
        return [str(binary), *(args or [])]
    guard()
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_BIN", binary)
    monkeypatch.setattr(bridge, "_rust_bin_command", command)
    client = EngineServiceClient(bridge._spawn_engine_service_process, availability_check=binary.is_file)
    monkeypatch.setattr(bridge, "_ENGINE_SERVICE_CLIENT", client)
    raw_returns = {"a": [0, .2, -.1, .1], "b": [0, -.1, .2, 0]}
    raw_levels = {"a": [D(100), D(120), D(108), D("118.8")], "b": [D(100), D(90), D(108), D(108)]}
    expected_parent = [(a + b) / 2 for a, b in zip(raw_levels["a"], raw_levels["b"])]
    expected_curve = [v * 100 / expected_parent[1] for v in expected_parent[1:]]
    runs = []
    comparisons = []
    def compare(field, actual, expected):
        assert actual is not None and abs(D(str(actual)) - expected) <= D("1e-10"), (field, actual, expected)
        comparisons.append({"field": field, "actual": actual, "expected": str(expected), "absolute_tolerance": "1e-10"})
    original = pipeline.run_timeline_accounting_via_cli
    try:
        assert client.request("health", {}, timeout=5)["ready"]
        assert "strategy_composition_analysis_files" in client.request("capabilities", {}, timeout=5)["operations"]
        for variant, order, nav_scale in [("baseline", ["a", "b"], 1), ("source_order", ["b", "a"], 1), ("source_NAV_scale", ["a", "b"], 10)]:
            registry = AppRegistry(tmp_path / variant)
            input_payloads = []
            for source in ["a", "b"]:
                scale = nav_scale if source == "a" else 1
                def kernel(payload, scale=scale):
                    payload = deepcopy(payload)
                    payload["config"]["starting_equity"] *= scale
                    input_payloads.append(deepcopy(payload))
                    guard()
                    return original(payload)
                monkeypatch.setattr(pipeline, "run_timeline_accounting_via_cli", kernel)
                pipeline.save_source(registry, source, raw_returns[source], seconds=86400)
                decoded = pipeline.read_role(registry, source, "execution_equity_curve").to_pylist()
                for i, row in enumerate(decoded):
                    compare(f"{variant}.source.{source}.equity[{i}]", row["Equity_value"], raw_levels[source][i] * scale)
            job = pipeline.job_for(registry, order)
            parent_id = CompositionService(registry).run(job, lambda *_: None)["run_id"]
            parent_rows = pipeline.read_role(registry, parent_id, "composition_equity").to_pylist()
            for i, row in enumerate(parent_rows):
                compare(f"{variant}.parent.equity[{i}]", row["equity"], expected_parent[i])
            parent_files = [p for p in registry.build_run_paths(parent_id)["snapshot_dir"].rglob("*") if p.is_file()]
            before = {str(p): sha256(p.read_bytes()).hexdigest() for p in parent_files}
            saved = SavedCompositionResults(registry)
            calculation = {"schema_version": "strategy_composition_analysis.v2", "risk_free_rate_annual": 0.0, "minimum_acceptable_return_annual": 0.0, "interval_boundary": "left_open_right_closed", "initial_allocation_fee_policy": "no_initial_allocation_fee"}
            analysis_job = {"schema_version": "strategy_composition_job.v2", "name": variant, "execution_mode": "analyze_saved", "saved_composition_identity": saved.selection(parent_id)["saved_composition_identity"], "analysis_window": {"start_time_ms": parent_rows[1]["time_ms"], "end_time_ms": parent_rows[-1]["time_ms"]}, "calculation": calculation}
            import app.runtime.composition_service as service_module
            with monkeypatch.context() as local:
                local.setattr(service_module, "run_strategy_composition_files", lambda *a, **k: pytest.fail("analysis reran allocation"))
                guard()
                child = CompositionService(registry).run(analysis_job, lambda *_: None)["run_id"]
            manifest = pipeline.read_role(registry, child, "composition_analysis_manifest")
            curve = pipeline.read_role(registry, child, "composition_analysis_equity").to_pylist()
            compare(variant + ".initial_saved_equity", manifest["normalization"]["initial_saved_equity"], D(105))
            compare(variant + ".monetary_scale", manifest["normalization"]["monetary_scale"], D(100)/105)
            for i, row in enumerate(curve):
                compare(f"{variant}.analysis.equity[{i}]", row["equity"], expected_curve[i])
            compare(variant + ".total_return", manifest["metrics"]["total_return"]["value"], D(".08"))
            compare(variant + ".boundary_pnl", manifest["analysis_cash_attribution"]["boundary_closed_net_pnl"]["value"], D(8))
            assert manifest["analysis_trade_statistics"]["included_count"] == 0
            assert manifest["analysis_trade_statistics"]["excluded_boundary_count"] == 2
            assert manifest["analysis_trade_statistics"]["win_rate"]["value"] is None
            if variant == "baseline":
                timestamp = parent_rows[1]["time_ms"]
                one = deepcopy(analysis_job)
                one["analysis_window"] = {"start_time_ms": timestamp, "end_time_ms": timestamp}
                one_id = CompositionService(registry).run(one, lambda *_: None)["run_id"]
                one_manifest = pipeline.read_role(registry, one_id, "composition_analysis_manifest")
                assert one_manifest["return_interval_count"] == 0
                assert one_manifest["metrics"]["total_return"]["value"] is None
                one["analysis_window"] = {"start_time_ms": timestamp + 1, "end_time_ms": timestamp + 1}
                with pytest.raises(SavedCompositionError) as empty:
                    saved.admit(one)
                assert empty.value.code == "analysis_window_insufficient"
            assert before == {str(p): sha256(p.read_bytes()).hexdigest() for p in parent_files}
            guard()
            runs.append({"variant": variant, "parent": parent_id, "child": child, "raw_kernel_payloads": input_payloads, "job": job, "analysis_job": analysis_job, "curve": curve, "manifest": manifest, "parent_hashes": before})
        for run in runs[1:]:
            baseline_metrics = runs[0]["manifest"]["metrics"]
            assert set(run["manifest"]["metrics"]) == set(baseline_metrics)
            for key, dto in run["manifest"]["metrics"].items():
                baseline_dto = baseline_metrics[key]
                assert {k: v for k, v in dto.items() if k != "value"} == {k: v for k, v in baseline_dto.items() if k != "value"}, key
                if baseline_dto["value"] is None:
                    assert dto["value"] is None, key
                else:
                    compare(run["variant"] + ".invariant." + key, dto["value"], D(str(baseline_dto["value"])))
        with (tmp_path / "actual_variant_receipts.json").open("x") as f:
            json.dump({"runtime_sha256": expected_hash, "test_source_sha256": sha256(Path(__file__).read_bytes()).hexdigest(), "comparisons": comparisons, "runs": runs, "scope": "zero-cost actual source order and source NAV representation scale; not all monetary saved-parent scaling or full75 acceptance"}, f, indent=2)
    finally:
        client.close()
        guard()

def test_benchmark_validator_rejects_wrong_value_null_and_sample_metadata():
    """Harness sensitivity only, not an actual Rust acceptance receipt."""
    from tests.support.independent_analysis_oracle import assert_benchmark_comparison
    definition = {"formula_id": "test-only", "sample_count": 3, "sample_basis": "paired_intervals", "unit": "ratio"}
    args = {"field": "benchmark.beta", "actual": {"value": 2, "unavailable_reason": None}, "expected": D(2), "expected_reason": None, "definition": definition, "approved_definition": deepcopy(definition), "sample_count": 3}
    assert assert_benchmark_comparison(**args)["comparison_kind"] == "numeric"
    for mutated, reason in [({"actual": {"value": 3, "unavailable_reason": None}}, "value"), ({"actual": {"value": None, "unavailable_reason": "missing"}}, "null reason"), ({"sample_count": 2}, "sample_count")]:
        with pytest.raises(AssertionError, match=reason):
            assert_benchmark_comparison(**(args | mutated))
    null_args = args | {"actual": {"value": None, "unavailable_reason": "zero_benchmark_variance"}, "expected": None, "expected_reason": "zero_benchmark_variance"}
    assert assert_benchmark_comparison(**null_args)["comparison_kind"] == "null_contract"

def test_benchmark_event_time_cannot_be_future_even_when_available():
    from tests.support.independent_analysis_oracle import paired_grid_returns
    rows = [{"event_time_ms": 0, "as_of_time_ms": 0, "valid_until_time_ms": 0, "level": "100"}, {"event_time_ms": 11, "as_of_time_ms": 10, "valid_until_time_ms": 10, "level": "110"}]
    result = paired_grid_returns([0, 10], [D(100), D(102)], rows)
    assert result["interval_ids"] == []

def test_synthetic_benchmark_vectors_retain_raw_clock_currency_and_math():
    from tests.support.independent_analysis_oracle import synthetic_benchmark_vectors
    vectors = synthetic_benchmark_vectors()
    b1 = vectors["B1"]["independent_expected"]
    assert D(b1["benchmark_total_return"]) == D(".04")
    assert D(b1["excess_return"]) == D(".01")
    assert b1["paired_interval_ids"] == [1, 2, 3]
    for name in ["B2_future", "B2_stale"]:
        expected = vectors[name]["independent_expected"]
        assert expected["paired_interval_ids"] == [3]
        assert expected["n_dropped_intervals"] == 2
        assert expected["benchmark_total_return"] is None
    gap = vectors["B3"]["independent_expected"]
    assert gap["paired_interval_ids"] == [1, 4]
    assert list(map(D, gap["paired_benchmark_returns"])) == [D(".01"), D(".01")]
    assert gap["information_ratio_annualized"] is None
    assert gap["annualized_reason"] == "benchmark_noncontiguous_intervals"
    unequal = vectors["B1_unequal"]["independent_expected"]
    assert D(unequal["information_ratio_annualized"]) == pytest.approx(D(1)/D(3).sqrt(), rel=D("1e-25"))
    assert vectors["B4"]["independent_expected"]["error_code"] == "composition_currency_not_comparable"
    for vector in vectors.values():
        assert vector["raw_input"]["classification"] == "synthetic_test_vector"
        assert vector["raw_input"]["production_seed"] is False
        assert "risk_free_rate_annual" in vector["raw_input"]


def test_synthetic_clock_edges_do_not_look_ahead_or_bridge_a_gap():
    from tests.support.independent_analysis_oracle import synthetic_benchmark_vectors

    vectors = synthetic_benchmark_vectors()
    future = vectors["B2_future"]
    future_grid = future["raw_input"]["grid_ms"]
    future_row = future["raw_input"]["observations"][1]
    assert future_row["event_time_ms"] == future_grid[1]
    assert future_row["as_of_time_ms"] == future_grid[1] + 1
    assert future["independent_expected"]["paired_interval_ids"] == [3]
    assert future["independent_expected"]["lookahead_used"] is False

    stale = vectors["B2_stale"]
    stale_grid = stale["raw_input"]["grid_ms"]
    stale_row = stale["raw_input"]["observations"][1]
    assert stale_row["event_time_ms"] == stale_grid[1] - 1
    assert stale_row["valid_until_time_ms"] == stale_grid[1] - 1
    assert stale["independent_expected"]["paired_interval_ids"] == [3]

    gap = vectors["B3"]["independent_expected"]
    assert gap["paired_interval_ids"] == [1, 4]
    assert 2 not in gap["paired_interval_ids"] and 3 not in gap["paired_interval_ids"]
    assert list(map(D, gap["paired_benchmark_returns"])) == [D(".01"), D(".01")]


def test_nonzero_constant_benchmark_and_proportional_tracking_are_exact_zero():
    """Decimal fixture checks only; actual floating-point SUT verdict pending."""
    from tests.support.independent_analysis_oracle import synthetic_benchmark_vectors
    vectors = synthetic_benchmark_vectors()
    constant = vectors["B_constant_nonzero"]["independent_expected"]
    assert list(map(D, constant["paired_benchmark_returns"])) == [D(".1")] * 3
    assert D(constant["benchmark_sample_variance"]) == 0
    assert constant["beta"] is None and constant["alpha_period"] is None
    assert constant["beta_unavailable_reason"] == "zero_benchmark_variance"
    assert constant["information_ratio_period"] is not None
    proportional = vectors["B_zero_tracking"]["independent_expected"]
    assert list(map(D, proportional["paired_portfolio_returns"])) == list(map(D, proportional["paired_benchmark_returns"]))
    assert D(proportional["tracking_sample_variance"]) == 0
    assert D(proportional["beta"]) == 1
    assert D(proportional["alpha_period"]) == 0
    assert proportional["information_ratio_period"] is None
    assert proportional["information_ratio_annualized"] is None
