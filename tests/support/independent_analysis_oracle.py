"""Independent Decimal fixtures for the approved Phase 23-A/B contracts.

This module contains no product imports and performs no engine execution.  Raw
inputs are fixed here; expected values are derived directly from those inputs.
"""

from __future__ import annotations

from decimal import Decimal
from hashlib import sha256
import json
from typing import Iterable


D = Decimal
DAY_MS = 86_400_000
YEAR_DAYS = D(365)


def decimal(value: object) -> Decimal:
    return value if isinstance(value, Decimal) else D(str(value))


def mean(values: Iterable[Decimal]) -> Decimal:
    items = list(values)
    return sum(items, D(0)) / D(len(items))


def sample_variance(values: Iterable[Decimal]) -> Decimal | None:
    items = list(values)
    if len(items) < 2:
        return None
    center = mean(items)
    return sum((value - center) ** 2 for value in items) / D(len(items) - 1)


def sample_covariance(left: Iterable[Decimal], right: Iterable[Decimal]) -> Decimal | None:
    xs, ys = list(left), list(right)
    if len(xs) != len(ys) or len(xs) < 2:
        return None
    x_bar, y_bar = mean(xs), mean(ys)
    return sum((x - x_bar) * (y - y_bar) for x, y in zip(xs, ys)) / D(len(xs) - 1)


def sample_std(values: Iterable[Decimal]) -> Decimal | None:
    variance = sample_variance(values)
    return None if variance is None else variance.sqrt()


def interval_rate(annual_rate: Decimal, elapsed_ms: int) -> Decimal:
    exponent = D(elapsed_ms) / D(DAY_MS) / YEAR_DAYS
    return ((D(1) + annual_rate).ln() * exponent).exp() - D(1)


def returns_from_levels(levels: Iterable[Decimal]) -> list[Decimal]:
    items = list(levels)
    return [right / left - D(1) for left, right in zip(items, items[1:])]


def configured_mar_metrics(
    returns: list[Decimal], elapsed_ms: list[int], annual_mar: Decimal
) -> dict[str, Decimal | None]:
    mar = [interval_rate(annual_mar, elapsed) for elapsed in elapsed_ms]
    excess = [value - floor for value, floor in zip(returns, mar)]
    downside = (sum(min(value, D(0)) ** 2 for value in excess) / D(len(excess))).sqrt()
    elapsed_years = D(sum(elapsed_ms)) / D(DAY_MS) / YEAR_DAYS
    periods_per_year = D(len(returns)) / elapsed_years
    return {
        "downside_risk_mar_configured": downside,
        "annualized_downside_risk_mar_configured": downside * periods_per_year.sqrt(),
        "sortino_mar_configured": None
        if downside == 0
        else mean(excess) / downside * periods_per_year.sqrt(),
    }


def relative_metrics(
    portfolio_returns: list[Decimal],
    benchmark_returns: list[Decimal],
    elapsed_ms: list[int],
    annual_rf: Decimal,
    *,
    interval_ids: list[int],
) -> dict[str, Decimal | str | None]:
    """IDs are ordered positions on the original complete valuation grid."""
    count = len(portfolio_returns)
    if not count or not (count == len(benchmark_returns) == len(elapsed_ms) == len(interval_ids)):
        raise ValueError("paired interval lengths must match and be nonempty")
    if any(duration <= 0 for duration in elapsed_ms) or any(right <= left for left, right in zip(interval_ids, interval_ids[1:])):
        raise ValueError("interval durations and grid order must be positive")
    contiguous = all(right == left + 1 for left, right in zip(interval_ids, interval_ids[1:]))
    variance = sample_variance(benchmark_returns)
    beta = None if variance in {None, D(0)} else sample_covariance(portfolio_returns, benchmark_returns) / variance
    rf = [interval_rate(annual_rf, elapsed) for elapsed in elapsed_ms]
    alpha = None if beta is None else mean(
        (rp - rate) - beta * (rb - rate)
        for rp, rb, rate in zip(portfolio_returns, benchmark_returns, rf)
    )
    tracking = [rp - rb for rp, rb in zip(portfolio_returns, benchmark_returns)]
    tracking_std = sample_std(tracking)
    period_ir = None if tracking_std in {None, D(0)} else mean(tracking) / tracking_std
    elapsed_years = D(sum(elapsed_ms)) / D(DAY_MS) / YEAR_DAYS
    return {
        "beta": beta,
        "alpha_period": alpha,
        "information_ratio_period": period_ir,
        "information_ratio_annualized": None
        if period_ir is None or not contiguous
        else period_ir * (D(len(tracking)) / elapsed_years).sqrt(),
        "annualized_reason": "benchmark_noncontiguous_intervals" if not contiguous else ("insufficient_or_zero_tracking_variance" if period_ir is None else None),
        "paired_interval_count": D(len(tracking)),
        "paired_elapsed_years": elapsed_years,
    }


def paired_grid_returns(times: list[int], portfolio: list[Decimal], observations: list[dict]) -> dict:
    """Select attested endpoints first, then pair only original adjacent rows."""
    if len(times) != len(portfolio) or any(b <= a for a, b in zip(times, times[1:])):
        raise ValueError("original grid must be aligned and strictly increasing")
    selected = []
    for endpoint in times:
        eligible = [row for row in observations if row.get("event_time_ms", row["as_of_time_ms"]) <= endpoint and row["as_of_time_ms"] <= endpoint <= row["valid_until_time_ms"]]
        row = max(eligible, key=lambda item: item["as_of_time_ms"]) if eligible else None
        selected.append(None if row is None else decimal(row["level"]))
    ids = [i for i in range(1, len(times)) if selected[i - 1] is not None and selected[i] is not None]
    return {
        "interval_ids": ids,
        "portfolio_returns": [portfolio[i] / portfolio[i - 1] - D(1) for i in ids],
        "benchmark_returns": [selected[i] / selected[i - 1] - D(1) for i in ids],
        "elapsed_ms": [times[i] - times[i - 1] for i in ids],
    }


def _serial(value: object) -> object:
    if isinstance(value, Decimal):
        return format(value, "f")
    if isinstance(value, dict):
        return {key: _serial(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_serial(item) for item in value]
    return value


def _case(case_id: str, raw: dict[str, object], expected: dict[str, object]) -> dict[str, object]:
    body = {"case_id": case_id, "raw_input": raw, "independent_expected": expected}
    serial = _serial(body)
    encoded = json.dumps(serial, sort_keys=True, separators=(",", ":")).encode()
    serial["fixture_sha256"] = sha256(encoded).hexdigest()
    return serial


def analysis_trade_scope(entry: int, exit_time: int | None, first: int, last: int) -> str:
    """Analysis opening policy; intentionally separate from legacy v1 pooling."""
    if exit_time is None or exit_time > last:
        return "open_at_end"
    if exit_time <= first:
        return "outside_window"
    return "boundary_closed" if entry <= first else "closed"


def normalize_saved_window(parent_raw: dict[str, object]) -> dict[str, object]:
    """Normalize copied saved money fields without mutating parent evidence."""
    times = parent_raw["window_rows_ms"]
    equities = list(map(decimal, parent_raw["equity"]))
    if not times or len(times) != len(equities) or any(right <= left for left, right in zip(times, times[1:])):
        raise ValueError("saved interval grid must be nonempty, aligned and strictly increasing")
    selected_flows = [row for row in parent_raw["flows"] if times[0] < row["time_ms"] <= times[-1]]
    selected_fee = decimal(parent_raw["outer_fee"]) if times[0] < parent_raw["outer_fee_posted_ms"] <= times[-1] else D(0)
    for left, right, before, after in zip(times, times[1:], equities, equities[1:]):
        rows = [row for row in selected_flows if left < row["time_ms"] <= right]
        for row in rows:
            assert decimal(row["gross"]) - decimal(row["trade"]) - decimal(row["borrow"]) == decimal(row["net"]), "flow cost reconciliation"
        net = sum((decimal(row["net"]) for row in rows), D(0))
        fee = selected_fee if left < parent_raw["outer_fee_posted_ms"] <= right else D(0)
        assert net - fee == after - before, f"raw interval ({left},{right}]"
    first_equity = decimal(parent_raw["equity"][0])
    scale = D(100) / first_equity
    scaled_flows = [
        {
            **row,
            **{key: decimal(row[key]) * scale for key in ("gross", "trade", "borrow", "net")},
        }
        for row in selected_flows
    ]
    normalized_nav = [decimal(value) * scale for value in parent_raw["equity"]]
    outer_fee = selected_fee * scale
    cash_total = sum((row["net"] for row in scaled_flows), D(0)) - outer_fee
    nav_delta = normalized_nav[-1] - normalized_nav[0]
    assert cash_total == nav_delta, "aggregate cash/NAV reconciliation over (first,last]"
    return {
        "initial_saved_equity": first_equity,
        "normalized_initial_nav": D(100),
        "monetary_scale": scale,
        "monetary_unit": "index_units",
        "normalized_nav": normalized_nav,
        "scaled_carried_sleeve_value": decimal(parent_raw["carried_sleeve_value"]) * scale,
        "scaled_transfer": decimal(parent_raw["transfer"]) * scale,
        "scaled_flows": scaled_flows,
        "scaled_outer_fee": outer_fee,
        "excluded_first_row_fee_raw": decimal(parent_raw["first_row_outer_fee"]),
        "excluded_first_row_fee_scaled": decimal(parent_raw["first_row_outer_fee"]) * scale,
        "included_first_row_fee": D(0),
        "synthetic_entry_fee": D(0),
        "scaled_cash_reconciliation": cash_total,
        "normalized_nav_delta": nav_delta,
        "reconciles": cash_total == nav_delta,
    }


def phase23_cases() -> dict[str, dict[str, object]]:
    cases: dict[str, dict[str, object]] = {}

    a1_raw = {
        "window_rows_ms": [DAY_MS, 2 * DAY_MS, 3 * DAY_MS],
        "equity": [D(250), D("242.5"), D("264.25")],
        "pre_window_nav": D(275),
        "carried_holding": {"asset": "A", "weight": D("0.6")},
        "carried_sleeve_value": D(150),
        "transfer": D("12.5"),
        "first_row_outer_fee": D("2.5"),
        "outer_fee_posted_ms": 2 * DAY_MS,
        "outer_fee": D("1.25"),
        "flows": [
            {"time_ms": 2 * DAY_MS, "scope": "boundary_closed", "gross": D("7.5"), "trade": D("0.5"), "borrow": D("0.25"), "net": D("6.75")},
            {"time_ms": 2 * DAY_MS, "scope": "open_at_end", "gross": D("-12.25"), "trade": D("0.5"), "borrow": D("0.25"), "net": D(-13)},
            {"time_ms": 3 * DAY_MS, "scope": "open_at_end", "gross": D("22.25"), "trade": D("0.25"), "borrow": D("0.25"), "net": D("21.75")},
        ],
    }
    a1 = normalize_saved_window(a1_raw)
    cases["A1"] = _case(
        "A1",
        a1_raw,
        {
            "opening_state": "carried",
            "included_cost_interval": "(first,last]",
            **a1,
            "source_trade_cost_total": sum((row["trade"] for row in a1["scaled_flows"]), D(0)),
            "source_borrow_cost_total": sum((row["borrow"] for row in a1["scaled_flows"]), D(0)),
            "boundary_closed_net_pnl": a1["scaled_flows"][0]["net"],
            "open_cycle_net_pnl": sum((row["net"] for row in a1["scaled_flows"] if row["scope"] == "open_at_end"), D(0)),
            "outer_fee": a1["scaled_outer_fee"],
            "reconciled_change": a1["scaled_cash_reconciliation"],
            "drawdown_high_water": D(100),
            "max_drawdown": a1["normalized_nav"][1] / a1["normalized_nav"][0] - D(1),
            "carried_pre_window_nav_raw": a1_raw["pre_window_nav"],
            "carried_pre_window_nav_normalized": a1_raw["pre_window_nav"] * a1["monetary_scale"],
        },
    )

    cases["A2"] = _case(
        "A2",
        {"timestamps_ms": [DAY_MS, 2 * DAY_MS], "fresh_weights_bps": [6000, 4000], "source_nav_change": D(2), "source_costs_already_in_nav": D("0.4"), "later_outer_fee": D("0.25")},
        {"identity_relation": "new_distinct_run", "initial_allocation_fee_policy": "no_initial_allocation_fee", "initial_fee": D(0), "source_cost_rededuction": D(0), "final_change": D(2) - D("0.25")},
    )

    held_units = D(50) / D(100)
    source_net = D(10) - D(1) - D("0.5")
    cases["A2L"] = _case(
        "A2L",
        {"saved_prior_sleeve_value": D(50), "pinned_source_nav": D(100), "source_flow": {"gross": D(10), "trade": D(1), "borrow": D("0.5")}, "saved_sleeve_pnl": D("4.25")},
        {"held_units": held_units, "scaled_gross": D(10) * held_units, "scaled_trade": D(1) * held_units, "scaled_borrow": D("0.5") * held_units, "scaled_net": source_net * held_units, "allocation_rerun": False, "reconciles": source_net * held_units == D("4.25")},
    )
    cases["A2F"] = _case(
        "A2F",
        {"missing_pinned_flow_at_ms": 2 * DAY_MS, "ambiguous_matches": 0},
        {"status": "rejected", "error_code": "saved_composition_boundary_evidence_insufficient", "inferred_zero": False},
    )
    cases["A2V2"] = _case(
        "A2V2",
        {"initial_saved_equity": a1_raw["equity"][0], "sealed_period_ledger": a1_raw["flows"]},
        {"monetary_scale": a1["monetary_scale"], "unit": "index_units", "source_gross_total": D(7), "source_trade_cost_total": D("0.5"), "source_borrow_cost_total": D("0.3"), "boundary_closed_net_pnl": D("2.7"), "open_cycle_net_pnl": D("3.5"), "net_total": D("6.2")},
    )
    cases["A3"] = _case(
        "A3",
        {"empty_rows": [], "one_point_rows": [{"time_ms": DAY_MS, "net_nav": D(100)}]},
        {"empty_error_code": "analysis_window_insufficient", "one_point_return_sample_count": D(0), "one_point_metric_reason": "no_return_observations"},
    )
    first_effective = 2 * DAY_MS
    cases["A4"] = _case(
        "A4",
        {"first_effective_time_ms": first_effective, "trades": [
            {"entry_time_ms": first_effective - 1, "exit_time_ms": 3 * DAY_MS, "scope": "boundary_closed", "net": D("2.7"), "trade": D("0.2"), "borrow": D("0.1")},
            {"entry_time_ms": first_effective, "exit_time_ms": 3 * DAY_MS, "scope": "boundary_closed", "net": D("1.2"), "trade": D("0.1"), "borrow": D("0.05")},
            {"entry_time_ms": first_effective + 1, "exit_time_ms": 3 * DAY_MS, "scope": "closed", "net": D(2), "source_return": D("0.04")},
            {"entry_time_ms": first_effective + 2, "exit_time_ms": 3 * DAY_MS, "scope": "closed", "net": D(-1), "source_return": D("-0.02")},
        ]},
        {"boundary_entry_policy": "entry_time_ms <= first_effective_time_ms", "boundary_excluded_count": D(2), "equal_first_is_boundary": True, "complete_count": D(2), "funded_win_rate": D("0.5"), "funded_win_rate_definition_key": "analysis_cash_attribution.win_rate", "funded_win_rate_sample_basis": "attributed_closed_cycles", "source_win_rate": D("0.5"), "source_win_rate_definition_key": "analysis_trade_statistics.win_rate", "source_win_rate_sample_basis": "source_closed_cycles", "closed_net_pnl": D(1), "boundary_closed_net_pnl": D("3.9"), "boundary_trade_cost": D("0.3"), "boundary_borrow_cost": D("0.15"), "cost_total_formula_ids": ["cash_attribution.source_trade_cost_total.v2", "cash_attribution.source_borrow_cost_total.v2"], "cost_total_sample_basis": "attributed_all_cycles"},
    )

    a4 = cases["A4"]
    trades = a4["raw_input"]["trades"]
    scopes = [analysis_trade_scope(row["entry_time_ms"], row["exit_time_ms"], first_effective, 3 * DAY_MS) for row in trades]
    boundary = [row for row, scope in zip(trades, scopes) if scope == "boundary_closed"]
    complete = [row for row, scope in zip(trades, scopes) if scope == "closed"]
    derived = dict(a4["independent_expected"])
    derived.update({
        "boundary_excluded_count": D(len(boundary)),
        "equal_first_is_boundary": scopes[1] == "boundary_closed",
        "complete_count": D(len(complete)),
        "funded_win_rate": D(sum(decimal(row["net"]) > 0 for row in complete)) / D(len(complete)),
        "source_win_rate": D(sum(decimal(row["source_return"]) > 0 for row in complete)) / D(len(complete)),
        "closed_net_pnl": sum((decimal(row["net"]) for row in complete), D(0)),
        "boundary_closed_net_pnl": sum((decimal(row["net"]) for row in boundary), D(0)),
        "boundary_trade_cost": sum((decimal(row["trade"]) for row in boundary), D(0)),
        "boundary_borrow_cost": sum((decimal(row["borrow"]) for row in boundary), D(0)),
    })
    cases["A4"] = _case("A4", a4["raw_input"], derived)

    portfolio_levels = [D(100), D(102), D(101), D(105)]
    benchmark_levels = [D(200), D(202), D(204), D(208)]
    elapsed = [DAY_MS, DAY_MS, DAY_MS]
    portfolio_returns = returns_from_levels(portfolio_levels)
    benchmark_returns = returns_from_levels(benchmark_levels)
    relative = relative_metrics(portfolio_returns, benchmark_returns, elapsed, D("0.0365"), interval_ids=[1, 2, 3])
    mar = configured_mar_metrics(portfolio_returns, elapsed, D("0.073"))
    elapsed_years = D(3) / YEAR_DAYS
    cases["B1"] = _case(
        "B1",
        {"benchmark_kind": "passive_total_return_price", "price_kind": "total_return_index", "currency": "USD", "portfolio_levels": portfolio_levels, "benchmark_levels": benchmark_levels, "elapsed_ms": elapsed, "risk_free_rate_annual": D("0.0365"), "minimum_acceptable_return_annual": D("0.073")},
        {"label": "buy_and_hold", "benchmark_total_return": benchmark_levels[-1] / benchmark_levels[0] - D(1), "benchmark_cagr": ((benchmark_levels[-1] / benchmark_levels[0]).ln() * (D(1) / elapsed_years)).exp() - D(1), "portfolio_total_return": portfolio_levels[-1] / portfolio_levels[0] - D(1), "excess_return": (portfolio_levels[-1] / portfolio_levels[0]) - (benchmark_levels[-1] / benchmark_levels[0]), **relative, **mar},
    )
    cases["B1S"] = _case(
        "B1S",
        {"benchmark_kind": "saved_strategy_nav", "portfolio_levels": portfolio_levels, "comparator_levels": benchmark_levels, "elapsed_ms": elapsed, "risk_free_rate_annual": D("0.0365"), "interval_ids": [1, 2, 3]},
        {"label": "strategy_comparator", "relative_metrics": relative, "bah_fields": None, "bah_unavailable_reason": "not_passive_benchmark", "price_kind": None},
    )
    strategy_raw = cases["B1S"]["raw_input"]
    strategy_expected = dict(cases["B1S"]["independent_expected"])
    strategy_expected["relative_metrics"] = relative_metrics(
        returns_from_levels(map(decimal, strategy_raw["portfolio_levels"])),
        returns_from_levels(map(decimal, strategy_raw["comparator_levels"])),
        strategy_raw["elapsed_ms"], decimal(strategy_raw["risk_free_rate_annual"]),
        interval_ids=strategy_raw["interval_ids"],
    )
    cases["B1S"] = _case("B1S", strategy_raw, strategy_expected)
    cases["B2"] = _case(
        "B2",
        {"endpoint_ms": 2 * DAY_MS, "observations": [{"as_of_time_ms": 2 * DAY_MS + 1, "valid_until_time_ms": 3 * DAY_MS}, {"as_of_time_ms": DAY_MS, "valid_until_time_ms": 2 * DAY_MS - 1}]},
        {"selected_observation": None, "paired_interval_count": D(0), "reason": "benchmark_stale_or_outside_coverage", "lookahead_used": False},
    )
    cases["B3"] = _case(
        "B3",
        {"grid_interval_ids": [1, 2, 3], "retained_interval_ids": [1, 3], "portfolio_returns": [D("0.02"), D("-0.01")], "benchmark_returns": [D("0.01"), D("0.01")]},
        {"paired_interval_count": D(2), "complete_window_interval_count": D(3), "contiguous": False, "benchmark_total_return": None, "excess_return": None, "window_reason": "benchmark_window_coverage_incomplete", "beta": None, "alpha": None, "beta_reason": "zero_benchmark_variance", "information_ratio_annualized": None, "annualized_reason": "benchmark_noncontiguous_intervals"},
    )
    cases["B4"] = _case(
        "B4",
        {"portfolio_currency": "USD", "benchmark_currency": "EUR", "fx_identity": None},
        {"status": "rejected", "error_code": "composition_currency_not_comparable", "metric_values": None, "automatic_fx": False},
    )
    return cases


def typed_fixture_manifest() -> dict[str, object]:
    cases = phase23_cases()
    return {
        "schema_version": "lo2cin4bt.phase23_ab_independent_fixture_manifest.v1",
        "request_schema": "strategy_composition_job.v2",
        "analysis_calculation_schema": "strategy_composition_analysis.v2",
        "analysis_result_ref_schema": "strategy_composition_analysis_bundle_ref.v2",
        "analysis_interval": "(first_effective_time,last_effective_time]",
        "case_ids": list(cases),
        "cases": cases,
    }

def assert_benchmark_comparison(*, field: str, actual: dict, expected: Decimal | None,
                                expected_reason: str | None, definition: dict,
                                approved_definition: dict, sample_count: int,
                                tolerance: Decimal = D("1e-10")) -> dict:
    """Shared validator for actual benchmark DTOs; emit only after comparison.

    Frozen definitions are review inputs, never learned from the SUT output.
    The caller binds receipts to successful execution and input/runtime hashes.
    """
    assert definition == approved_definition, f"{field}: definition"
    assert definition["sample_count"] == sample_count, f"{field}: sample_count"
    assert actual["unavailable_reason"] == expected_reason, f"{field}: null reason"
    if expected is None:
        assert actual["value"] is None, f"{field}: expected null"
    else:
        assert expected_reason is None and actual["value"] is not None, f"{field}: numeric availability"
        value = decimal(actual["value"])
        assert value.is_finite() and abs(value - expected) <= tolerance, f"{field}: value"
    return {"field": field, "actual": actual, "independent_expected": _serial(expected),
            "expected_reason": expected_reason, "definition": definition,
            "expected_sample_count": sample_count, "absolute_tolerance": str(tolerance),
            "comparison_kind": "null_contract" if expected is None else "numeric"}

def synthetic_benchmark_vectors() -> dict[str, dict]:
    """Fixed synthetic inputs, never a production attestation or market claim."""
    vectors = {}
    origin = 1767225600000  # 2026-01-01T00:00:00Z
    for name in ["B1", "B1S", "B2_future", "B2_stale", "B3", "B4", "B1_unequal", "B_constant_nonzero", "B_zero_tracking"]:
        grid = [origin + i * DAY_MS for i in range(4)]
        portfolio = list(map(D, ["100", "102", "101", "105"]))
        levels = list(map(D, ["200", "202", "204", "208"]))
        if name == "B_constant_nonzero":
            levels = list(map(D, ["100", "110", "121", "133.1"]))
        elif name == "B_zero_tracking":
            levels = list(map(D, ["200", "204", "202", "210"]))
        if name == "B3":
            grid = [origin + i * DAY_MS for i in range(5)]
            portfolio = list(map(D, ["100", "102", "103", "104", "102.96"]))
            levels = list(map(D, ["100", "101", "999", "102.01", "103.0301"]))
        elif name == "B1_unequal":
            grid = [origin, origin + 365 * DAY_MS, origin + 3 * 365 * DAY_MS]
            portfolio = list(map(D, ["100", "120", "132"]))
            levels = list(map(D, ["100", "110", "121"]))
        observations = [{"event_time_ms": t, "as_of_time_ms": t, "valid_until_time_ms": t, "level": value} for t, value in zip(grid, levels)]
        if name == "B3":
            observations.pop(2)
        elif name == "B2_future":
            observations[1]["as_of_time_ms"] += 1
            observations[1]["valid_until_time_ms"] += 1
        elif name == "B2_stale":
            observations[1]["as_of_time_ms"] -= 1
            observations[1]["event_time_ms"] -= 1
            observations[1]["valid_until_time_ms"] -= 1
        annual_rf = D(".1") if name == "B1_unequal" else D(".0365")
        annual_mar = D(".1") if name == "B1_unequal" else D(".073")
        raw = {
            "classification": "synthetic_test_vector", "production_seed": False,
            "benchmark_kind": "saved_strategy_nav" if name == "B1S" else "passive_total_return_price",
            "series_semantics": "saved_strategy_nav" if name == "B1S" else "passive_total_return",
            "portfolio_currency": "USD", "valuation_currency": "EUR" if name == "B4" else "USD",
            "adjustment_basis": "fixture_defined_total_return_index_not_market_data",
            "calendar_id": "SYNTHETIC_UTC_GRID", "coverage_start_ms": grid[0], "coverage_end_ms": grid[-1],
            "grid_ms": grid, "portfolio_levels": portfolio, "observations": observations,
            "risk_free_rate_annual": annual_rf, "minimum_acceptable_return_annual": annual_mar,
        }
        paired = paired_grid_returns(grid, portfolio, observations)
        ids = paired["interval_ids"]
        complete = len(ids) == len(grid) - 1
        contiguous = all(b == a + 1 for a, b in zip(ids, ids[1:]))
        expected = {"n_portfolio_intervals": len(grid)-1, "n_paired_intervals": len(ids), "n_dropped_intervals": len(grid)-1-len(ids), "paired_interval_ids": ids, "complete_window_coverage": complete, "paired_contiguous": contiguous, "paired_elapsed_ms": sum(paired["elapsed_ms"]), "paired_portfolio_returns": paired["portfolio_returns"], "paired_benchmark_returns": paired["benchmark_returns"]}
        if name == "B4":
            expected = {"status": "rejected", "error_code": "composition_currency_not_comparable", "metric_values": None}
        else:
            if len(ids) >= 2:
                expected.update(relative_metrics(paired["portfolio_returns"], paired["benchmark_returns"], paired["elapsed_ms"], annual_rf, interval_ids=ids))
            else:
                expected.update({"beta": None, "alpha_period": None, "information_ratio_period": None, "information_ratio_annualized": None, "relative_unavailable_reason": "insufficient_paired_intervals"})
            if name == "B_constant_nonzero":
                expected.update({"benchmark_sample_variance": sample_variance(paired["benchmark_returns"]), "beta_unavailable_reason": "zero_benchmark_variance", "alpha_unavailable_reason": "zero_benchmark_variance"})
            if name == "B_zero_tracking":
                differences = [a-b for a,b in zip(paired["portfolio_returns"], paired["benchmark_returns"])]
                expected.update({"tracking_sample_variance": sample_variance(differences), "information_ratio_unavailable_reason": "zero_tracking_error"})
            if complete:
                ratio = levels[-1]/levels[0]
                years = D(grid[-1]-grid[0])/D(DAY_MS)/D(365)
                expected.update({"benchmark_total_return": ratio-1, "benchmark_cagr": (ratio.ln()/years).exp()-1, "excess_return": portfolio[-1]/portfolio[0]-ratio})
            else:
                expected.update({"benchmark_total_return": None, "benchmark_cagr": None, "excess_return": None, "window_unavailable_reason": "benchmark_window_coverage_incomplete"})
            expected.update(configured_mar_metrics(returns_from_levels(portfolio), [b-a for a,b in zip(grid,grid[1:])], annual_mar))
            if name == "B1S":
                expected.update({"public_namespace": "benchmark_strategy", "bah_fields": None, "bah_unavailable_reason": "not_passive_benchmark"})
            else:
                expected["public_namespace"] = "benchmark_passive"
            if name in {"B2_future", "B2_stale"}:
                expected["lookahead_used"] = False
        vectors[name] = _case(name, raw, expected)
    return vectors
