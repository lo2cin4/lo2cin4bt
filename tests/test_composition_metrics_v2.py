"""Independent Decimal funding oracle against saved Rust/API/Parquet results.

The oracle neither imports the composer nor derives expected values from its
output. Synthetic source returns have zero internal costs and one long cycle.
"""
from decimal import Decimal, localcontext
import math
import statistics

import pytest

from app.api.composition_queries import CompositionQueries
from app.runtime.composition_service import CompositionService
from app.runtime.registry import AppRegistry
from tests.test_composition_saved_pipeline import job_for, read_role, save_source


def reference_curve(source_returns, periodic, fee_bps):
    with localcontext() as context:
        context.prec = 50
        rate = Decimal(fee_bps) / 10000
        values = [Decimal(50), Decimal(50)]
        equity, fees = [Decimal(100)], [Decimal(0)]
        pnl = [Decimal(0), Decimal(0)]
        turnovers = []
        for i in range(1, len(source_returns[0])):
            before = [value * (1 + Decimal(str(source_returns[j][i]))) for j, value in enumerate(values)]
            pnl = [total + value - previous for total, value, previous in zip(pnl, before, values)]
            gross = sum(before)
            paid = Decimal(0)
            if periodic and i + 1 < len(source_returns[0]):
                low, high = Decimal(0), gross
                for _ in range(180):
                    net = (low + high) / 2
                    cost = rate * sum(abs(net / 2 - value) for value in before)
                    if net + cost > gross:
                        high = net
                    else:
                        low = net
                net = (low + high) / 2
                values, paid = [net / 2, net / 2], gross - net
                turnovers.append(float(sum(abs(v - net/2) for v in before) / gross))
            else:
                values = before
            equity.append(sum(values))
            fees.append(paid)
        return [float(v) for v in equity], [float(v) for v in fees], [float(v) for v in pnl], turnovers


@pytest.mark.parametrize("seconds", [3600, 86400])
@pytest.mark.parametrize("periodic,fee_bps", [(False, 0), (True, 0), (True, 10)])
def test_saved_metrics_v2_match_decimal_oracle_and_every_reader(tmp_path, seconds, periodic, fee_bps):
    returns = [[0, .2, -.1, .05, -.04, .08, 0], [0, -.1, .15, -.07, .12, -.02, 0]]
    registry = AppRegistry(tmp_path)
    for index, sequence in enumerate(returns):
        save_source(registry, f"source{index}", sequence, seconds=seconds)
    job = job_for(registry, ["source0", "source1"])
    job["config"].update(mode="periodic" if periodic else "initial_only", rebalance_schedule="every_observation" if periodic else None, rebalance_fee_bps=fee_bps)
    result = CompositionService(registry).run(job, lambda *_: None)
    run = result["run_id"]
    expected, expected_fees, expected_pnl, turnovers = reference_curve(returns, periodic, fee_bps)
    curve = read_role(registry, run, "composition_equity")
    assert curve["equity"].to_pylist() == pytest.approx(expected, rel=1e-10, abs=1e-9)
    assert curve["rebalance_fee"].to_pylist() == pytest.approx(expected_fees, rel=1e-10, abs=1e-9)
    assert curve["rebalance_scheduled"].to_pylist() == [periodic and 0 < i < len(expected)-1 for i in range(len(expected))]
    manifest = read_role(registry, run, "composition_manifest")
    assert manifest["metric_contract_version"] == "composition_metrics.v2"
    values = manifest["metrics"]
    periods = 365 * 86400 / seconds
    samples = [current / previous - 1 for previous, current in zip(expected, expected[1:])]
    downside = math.sqrt(sum(min(v, 0)**2 for v in samples) / len(samples))
    assert values["downside_risk_mar_zero"]["value"] == pytest.approx(downside, abs=1e-12)
    assert values["sortino_mar_zero"]["value"] == pytest.approx(statistics.mean(samples) / downside * math.sqrt(periods), rel=1e-9)
    rf = math.expm1(math.log1p(.04) / periods)
    assert values["sharpe_effective_rf"]["value"] == pytest.approx((statistics.mean(samples)-rf)/statistics.stdev(samples)*math.sqrt(periods), rel=1e-9)
    assert values["return_sample_count"]["value"] == len(samples)
    assert values["profitable_period_ratio"]["value"] == sum(v > 0 for v in samples)/len(samples)

    assert values["annualized_downside_risk_mar_zero"]["value"] == pytest.approx(downside * math.sqrt(periods))
    peak = expected[0]
    drawdowns = []
    troughs = []
    trough = 0.0
    for equity in expected:
        peak = max(peak, equity)
        drawdown = equity / peak - 1
        if drawdown < 0:
            drawdowns.append(drawdown)
            trough = min(trough, drawdown)
        elif trough < 0:
            troughs.append(trough)
            trough = 0.0
    if trough < 0:
        troughs.append(trough)
    assert values["average_underwater_drawdown"]["value"] == pytest.approx(statistics.mean(drawdowns))
    assert values["average_episode_drawdown"]["value"] == pytest.approx(statistics.mean(troughs))
    assert values["scheduled_rebalances"]["value"] == len(turnovers)
    assert values["rebalance_count"]["value"] == len(turnovers)
    assert values["total_turnover"]["value"] == pytest.approx(sum(turnovers), abs=1e-12)
    for key in ["avg_turnover", "avg_scheduled_turnover"]:
        if turnovers:
            assert values[key]["value"] == pytest.approx(statistics.mean(turnovers), abs=1e-12)
        else:
            assert values[key]["value"] is None
    for key, expected_exposure in {
        "time_weighted_long_exposure": 1, "time_weighted_short_exposure": 0,
        "time_weighted_cash_weight": 0, "time_weighted_gross_exposure": 1,
        "time_weighted_net_exposure": 1, "time_weighted_gross_holdings": 1,
    }.items():
        assert values[key]["value"] == pytest.approx(expected_exposure, abs=1e-12)
    assets = read_role(registry, run, "composition_assets")
    assert assets["gross_weight"].to_pylist() == pytest.approx([1] * (len(expected)-1) + [0])

    cash = manifest["cash_attribution"]
    assert cash["closed_net_pnl"]["value"] == pytest.approx(sum(expected_pnl), abs=1e-8)
    assert cash["average_net_pnl"]["value"] == pytest.approx(sum(expected_pnl)/2, abs=1e-8)
    assert cash["winning_closed_count"]["value"] == sum(v > 0 for v in expected_pnl)
    assert cash["win_rate"]["value"] == sum(v > 0 for v in expected_pnl)/2

    assert cash["losing_closed_count"]["value"] == sum(v < 0 for v in expected_pnl)
    assert cash["flat_closed_count"]["value"] == sum(v == 0 for v in expected_pnl)
    assert cash["source_trade_cost_total"]["value"] == 0
    assert cash["source_borrow_cost_total"]["value"] == 0
    wins = [v for v in expected_pnl if v > 0]
    losses = [v for v in expected_pnl if v < 0]
    if wins and losses:
        assert cash["payoff_ratio"]["value"] == pytest.approx(statistics.mean(wins)/abs(statistics.mean(losses)))
    else:
        assert cash["payoff_ratio"]["value"] is None

    assert cash["reconciled_net_pnl"]["value"] == pytest.approx(expected[-1]-100, abs=1e-8)
    metric_ids = {f"{namespace}.{key}" for namespace in ["metrics", "cash_attribution", "trade_statistics"] for key, value in manifest[namespace].items() if isinstance(value, dict) and "value" in value}
    assert set(manifest["metric_definitions"]) == metric_ids
    assert manifest["metric_definitions"]["metrics.sortino_mar_zero"]["sample_count"] == len(samples)
    before = set(tmp_path.rglob("*.parquet"))
    queries = CompositionQueries(registry)
    overview = queries.overview(run)
    assert overview["metrics"] == manifest["metrics"]
    assert overview["metric_definitions"] == manifest["metric_definitions"]
    page = queries.table_page(run, "composition_equity", 1, 10)
    assert [row["equity"] for row in page["rows"]] == pytest.approx(expected)
    assert set(tmp_path.rglob("*.parquet")) == before


def test_nonzero_source_costs_and_outer_fees_are_reconciled_once(tmp_path, monkeypatch):
    from tests import test_composition_saved_pipeline as fixtures

    source_fee = .002
    outer_bps = 10
    original = fixtures.run_timeline_accounting_via_cli

    def actual_source_with_cost(payload):
        payload["config"]["cost_rate"] = source_fee
        return original(payload)

    # Alter only the synthetic source input; all ledgers and artifacts are still
    # generated, validated and read by the formal Rust/saved-result pipeline.
    monkeypatch.setattr(fixtures, "run_timeline_accounting_via_cli", actual_source_with_cost)
    returns = [[0, .2, -.1, .08, 0], [0, -.1, .02, -.04, 0]]
    registry = AppRegistry(tmp_path)
    for i, sequence in enumerate(returns):
        fixtures.save_source(registry, f"cost-source-{i}", sequence)
    job = fixtures.job_for(registry, ["cost-source-0", "cost-source-1"])
    job["config"].update(mode="periodic", rebalance_schedule="every_observation", rebalance_fee_bps=outer_bps)
    result = CompositionService(registry).run(job, lambda *_: None)
    # The common seed is post-entry-cost NAV. Only the exit debit falls inside
    # this composition's return intervals; it is a -source_fee terminal return.
    net_returns = [sequence[:-1] + [-source_fee] for sequence in returns]
    expected, fees, pnl, _ = reference_curve(net_returns, True, outer_bps)
    curve = fixtures.read_role(registry, result["run_id"], "composition_equity")
    manifest = fixtures.read_role(registry, result["run_id"], "composition_manifest")
    assert curve["equity"].to_pylist() == pytest.approx(expected, abs=1e-8)
    cash = manifest["cash_attribution"]
    assert cash["source_trade_cost_total"]["value"] == pytest.approx(expected[-2]*source_fee, abs=1e-8)
    assert cash["source_borrow_cost_total"]["value"] == 0
    assert cash["outer_rebalance_fees"] == pytest.approx(sum(fees), abs=1e-8)
    assert cash["reconciled_net_pnl"]["value"] == pytest.approx(expected[-1]-100, abs=1e-8)
    assert cash["closed_net_pnl"]["value"] == pytest.approx(sum(pnl), abs=1e-8)
    assert cash["winning_closed_count"]["value"] == 1
    assert cash["losing_closed_count"]["value"] == 1
    assert cash["payoff_ratio"]["value"] == pytest.approx(max(pnl)/abs(min(pnl)), abs=1e-9)
