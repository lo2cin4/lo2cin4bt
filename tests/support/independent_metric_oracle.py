"""Author-independent Decimal oracle for composition_metrics.v2 fixtures.

This module encodes the published formula contracts as small arithmetic
operations.  It never imports product metric or composition implementations.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from hashlib import sha256
import json
from typing import Mapping, Sequence


D = Decimal
DAY_MS = 86_400_000
YEAR_DAYS = D(365)


def decimal(value: object) -> Decimal:
    return value if isinstance(value, Decimal) else D(str(value))


def mean(values: Sequence[Decimal]) -> Decimal:
    return sum(values, D(0)) / D(len(values))


def sample_std(values: Sequence[Decimal]) -> Decimal | None:
    if len(values) < 2:
        return None
    average = mean(values)
    return (sum((value - average) ** 2 for value in values) / D(len(values) - 1)).sqrt()


def population_std(values: Sequence[Decimal]) -> Decimal | None:
    if not values:
        return None
    average = mean(values)
    return (sum((value - average) ** 2 for value in values) / D(len(values))).sqrt()


def linear_quantile(values: Sequence[Decimal], probability: Decimal) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    position = probability * D(len(ordered) - 1)
    lower = int(position)
    upper = lower if position == lower else lower + 1
    fraction = position - D(lower)
    return ordered[lower] + (ordered[upper] - ordered[lower]) * fraction


def lower_tail_mean(values: Sequence[Decimal], probability: Decimal) -> Decimal | None:
    if not values:
        return None
    ordered = sorted(values)
    raw = D(len(ordered)) * probability
    count = max(1, int(raw) if raw == int(raw) else int(raw) + 1)
    return mean(ordered[:count])


def standardized_moment(values: Sequence[Decimal], order: int) -> Decimal | None:
    std = population_std(values)
    if std is None or std == 0:
        return None
    average = mean(values)
    return mean([((value - average) / std) ** order for value in values])


def nav_from_returns(returns: Sequence[Decimal], seed: Decimal = D(100)) -> list[Decimal]:
    nav = [seed]
    for value in returns:
        nav.append(nav[-1] * (D(1) + value))
    return nav


def returns_from_nav(nav: Sequence[Decimal]) -> list[Decimal]:
    return [current / previous - D(1) for previous, current in zip(nav, nav[1:])]


def drawdown_summary(nav: Sequence[Decimal], times_ms: Sequence[int]) -> dict[str, Decimal]:
    peak_value = nav[0]
    peak_index = 0
    current_periods = 0
    longest_periods = 0
    longest_ms = 0
    underwater_values: list[Decimal] = []
    episode_minima: list[Decimal] = []
    episode_minimum: Decimal | None = None
    maximum = D(0)
    for index, value in enumerate(nav):
        if value >= peak_value:
            if episode_minimum is not None:
                episode_minima.append(episode_minimum)
            peak_value = value
            peak_index = index
            current_periods = 0
            episode_minimum = None
            continue
        drawdown = value / peak_value - D(1)
        maximum = min(maximum, drawdown)
        underwater_values.append(drawdown)
        episode_minimum = drawdown if episode_minimum is None else min(episode_minimum, drawdown)
        current_periods += 1
        longest_periods = max(longest_periods, current_periods)
        longest_ms = max(longest_ms, times_ms[index] - times_ms[peak_index])
    if episode_minimum is not None:
        episode_minima.append(episode_minimum)
    return {
        "max_drawdown": maximum,
        "average_drawdown": mean(episode_minima) if episode_minima else D(0),
        "average_underwater_drawdown": mean(underwater_values) if underwater_values else D("NaN"),
        "average_episode_drawdown": mean(episode_minima) if episode_minima else D("NaN"),
        "max_drawdown_duration_periods": D(longest_periods),
        "max_drawdown_duration_days": D(longest_ms) / D(DAY_MS),
    }


def distribution_summary(
    returns: Sequence[Decimal],
    *,
    periods_per_year: Decimal,
    annual_rf: Decimal,
) -> dict[str, Decimal | None]:
    average = mean(returns)
    sample = sample_std(returns)
    population = population_std(returns)
    downside = (sum(min(value, D(0)) ** 2 for value in returns) / D(len(returns))).sqrt()
    interval_rf = (D(1) + annual_rf) ** (D(1) / periods_per_year) - D(1)
    excess = [value - interval_rf for value in returns]
    excess_std = sample_std(excess)
    skewness = standardized_moment(returns, 3)
    kurtosis = standardized_moment(returns, 4)
    root_annual = periods_per_year.sqrt()
    negative = [min(value, D(0)) for value in returns if value < 0]
    legacy_downside = (sum(value ** 2 for value in negative) / D(len(negative))).sqrt() if negative else None
    nominal_rf = annual_rf / periods_per_year
    return {
        "annualized_std": None if sample is None else sample * root_annual,
        "annualized_downside_risk": None if legacy_downside is None else legacy_downside * root_annual,
        "sharpe": None if sample is None or sample == 0 else (average - nominal_rf) / sample * root_annual,
        "sortino": None if legacy_downside is None or legacy_downside == 0 else (average - nominal_rf) / legacy_downside * root_annual,
        "population_std": population,
        "var_95": linear_quantile(returns, D("0.05")),
        "var_99": linear_quantile(returns, D("0.01")),
        "cvar_95": lower_tail_mean(returns, D("0.05")),
        "cvar_99": lower_tail_mean(returns, D("0.01")),
        "skewness": skewness,
        "kurtosis": None if kurtosis is None else kurtosis - D(3),
        "downside_risk_mar_zero": downside,
        "annualized_downside_risk_mar_zero": downside * root_annual,
        "sortino_mar_zero": None if downside == 0 else average / downside * root_annual,
        "sharpe_effective_rf": (
            None if excess_std is None or excess_std == 0 else mean(excess) / excess_std * root_annual
        ),
        "return_sample_count": D(len(returns)),
        "profitable_period_ratio": D(sum(value > 0 for value in returns)) / D(len(returns)),
    }


def performance_summary(
    nav: Sequence[Decimal], times_ms: Sequence[int], periods_per_year: Decimal
) -> dict[str, Decimal | None]:
    returns = returns_from_nav(nav)
    elapsed_years = D(times_ms[-1] - times_ms[0]) / D(DAY_MS) / YEAR_DAYS
    total_return = nav[-1] / nav[0] - D(1)
    cagr = (nav[-1] / nav[0]) ** (D(1) / elapsed_years) - D(1)
    drawdown = drawdown_summary(nav, times_ms)
    max_drawdown = drawdown["max_drawdown"]
    return {
        "total_return": total_return,
        "cagr": cagr,
        "recovery_factor": None if max_drawdown == 0 else total_return / -max_drawdown,
        "calmar": None if max_drawdown == 0 else cagr / -max_drawdown,
        "periods_per_year": periods_per_year,
        "elapsed_years": elapsed_years,
        **distribution_summary(returns, periods_per_year=periods_per_year, annual_rf=D("0.04")),
        **drawdown,
    }


def calendar_month_returns(
    nav: Sequence[Decimal], times_ms: Sequence[int]
) -> list[dict[str, Decimal | int | str]] | None:
    grouped: dict[str, tuple[Decimal, int]] = {}
    for index in range(1, len(nav)):
        start = datetime.fromtimestamp(times_ms[index - 1] / 1000, tz=timezone.utc)
        end = datetime.fromtimestamp((times_ms[index] - 1) / 1000, tz=timezone.utc)
        if (start.year, start.month) != (end.year, end.month):
            return None
        key = f"{end.year:04d}-{end.month:02d}"
        factor, count = grouped.get(key, (D(1), 0))
        grouped[key] = (factor * nav[index] / nav[index - 1], count + 1)
    return [
        {"period": key, "net_return": factor - D(1), "interval_count": count}
        for key, (factor, count) in sorted(grouped.items())
    ]


@dataclass(frozen=True)
class Cycle:
    scope: str
    gross_pnl: Decimal
    trade_cost: Decimal
    borrow_cost: Decimal
    source_return: Decimal | None = None

    @property
    def net_pnl(self) -> Decimal:
        return self.gross_pnl - self.trade_cost - self.borrow_cost


def cash_trade_summary(cycles: Sequence[Cycle], outer_fee: Decimal) -> dict[str, Decimal | None]:
    complete = [cycle for cycle in cycles if cycle.scope == "closed"]
    boundary = [cycle for cycle in cycles if cycle.scope == "boundary_closed"]
    open_cycles = [cycle for cycle in cycles if cycle.scope == "open_at_end"]
    wins = [cycle.net_pnl for cycle in complete if cycle.net_pnl > 0]
    losses = [cycle.net_pnl for cycle in complete if cycle.net_pnl < 0]
    flat = [cycle.net_pnl for cycle in complete if cycle.net_pnl == 0]
    source_returns = [cycle.source_return for cycle in complete if cycle.source_return is not None]
    source_wins = [value for value in source_returns if value > 0]
    source_losses = [value for value in source_returns if value < 0]
    closed_net = sum((cycle.net_pnl for cycle in complete), D(0))
    gross_profit = sum(wins, D(0))
    gross_loss = -sum(losses, D(0))
    average_profit = mean(wins) if wins else None
    average_loss = mean(losses) if losses else None
    return {
        "closed_net_pnl": closed_net,
        "boundary_closed_net_pnl": sum((cycle.net_pnl for cycle in boundary), D(0)),
        "open_cycle_net_pnl": sum((cycle.net_pnl for cycle in open_cycles), D(0)),
        "gross_profit": gross_profit,
        "gross_loss": gross_loss,
        "win_rate": D(len(wins)) / D(len(complete)) if complete else None,
        "average_profit": average_profit,
        "average_loss": average_loss,
        "profit_factor": gross_profit / gross_loss if gross_loss else None,
        "winning_closed_count": D(len(wins)),
        "losing_closed_count": D(len(losses)),
        "flat_closed_count": D(len(flat)),
        "average_net_pnl": closed_net / D(len(complete)) if complete else None,
        "payoff_ratio": average_profit / -average_loss if average_profit is not None and average_loss else None,
        "source_trade_cost_total": sum((cycle.trade_cost for cycle in cycles), D(0)),
        "source_borrow_cost_total": sum((cycle.borrow_cost for cycle in cycles), D(0)),
        "reconciled_net_pnl": sum((cycle.net_pnl for cycle in cycles), D(0)) - outer_fee,
        "trade_statistics.win_rate": D(len(source_wins)) / D(len(source_returns)) if source_returns else None,
        "trade_statistics.average_trade_return": mean(source_returns) if source_returns else None,
        "trade_statistics.average_winning_trade_return": mean(source_wins) if source_wins else None,
        "trade_statistics.average_losing_trade_return": mean(source_losses) if source_losses else None,
    }


def cost_reconciliation(
    gross_pnl: Decimal, trade_cost: Decimal, borrow_cost: Decimal, outer_fee: Decimal
) -> Decimal:
    return gross_pnl - trade_cost - borrow_cost - outer_fee


def fixed_cost_stack_oracle() -> dict[str, Decimal | list[Decimal]]:
    """Hand-derived two-source fixture used by the actual CLI test.

    Source 0 opens a 50% short with 1% trade cost, then has three daily
    borrow charges at 36.5%/365 and closes. Source 1 is flat. Composition
    starts after the source opening observation, holds 50/50, rebalances at
    the next two observations with a 1% outer fee, and does not rebalance at
    the terminal observation.
    """
    source_equity = [D(100) * (D(1) - D("0.5") * D("0.01"))]
    borrow_costs: list[Decimal] = []
    for _ in range(3):
        borrow = source_equity[-1] * D("0.5") * D("0.365") / D(365)
        borrow_costs.append(borrow)
        source_equity.append(source_equity[-1] - borrow)
    closing_trade_cost = source_equity[-1] * D("0.5") * D("0.01")
    source_equity[-1] -= closing_trade_cost

    source_b_equity = [D(100), D(110), D(110), D(110)]
    sleeve_a = D(50)
    sleeve_b = D(50)
    source_units = sleeve_a / source_equity[0]
    outer_fees: list[Decimal] = []
    turnovers: list[Decimal] = []
    attributed_borrow = D(0)
    attributed_a = D(0)
    attributed_b = D(0)
    for index in range(1, 4):
        attributed_borrow += borrow_costs[index - 1] * source_units
        before_a, before_b = sleeve_a, sleeve_b
        sleeve_a *= source_equity[index] / source_equity[index - 1]
        sleeve_b *= source_b_equity[index] / source_b_equity[index - 1]
        attributed_a += sleeve_a - before_a
        attributed_b += sleeve_b - before_b
        if index < 3:
            gross = sleeve_a + sleeve_b
            low, high = D(0), gross
            for _ in range(200):
                net = (low + high) / D(2)
                half = net / D(2)
                fee = D("0.01") * (abs(half - sleeve_a) + abs(half - sleeve_b))
                if net + fee > gross:
                    high = net
                else:
                    low = net
            net = (low + high) / D(2)
            fee = gross - net
            outer_fees.append(fee)
            turnovers.append(fee / D("0.01") / gross)
            sleeve_a = sleeve_b = net / D(2)
            source_units = sleeve_a / source_equity[index]
    attributed_trade = closing_trade_cost * source_units
    source_a_return = -(D("0.5") + sum(borrow_costs, D(0)) + closing_trade_cost) / D(50)
    return {
        "source_equity": source_equity,
        "borrow_costs": borrow_costs,
        "closing_trade_cost": closing_trade_cost,
        "source_trade_cost_total": attributed_trade,
        "source_borrow_cost_total": attributed_borrow,
        "outer_rebalance_fees": sum(outer_fees, D(0)),
        "scheduled_rebalances": D(2),
        "rebalance_count": D(2),
        "total_turnover": sum(turnovers, D(0)),
        "avg_turnover": mean(turnovers),
        "avg_scheduled_turnover": mean(turnovers),
        "closed_net_pnl": attributed_a + attributed_b,
        "gross_profit": attributed_b,
        "gross_loss": -attributed_a,
        "average_profit": attributed_b,
        "average_loss": attributed_a,
        "profit_factor": attributed_b / -attributed_a,
        "payoff_ratio": attributed_b / -attributed_a,
        "win_rate": D("0.5"),
        "trade_statistics.win_rate": D("0.5"),
        "trade_statistics.average_trade_return": (source_a_return + D("0.1")) / D(2),
        "trade_statistics.average_winning_trade_return": D("0.1"),
        "trade_statistics.average_losing_trade_return": source_a_return,
        "reconciled_net_pnl": sleeve_a + sleeve_b - D(100),
    }


def exposure_fixture_oracle() -> dict[str, Decimal]:
    long = [D("0.30"), D("0.10"), D("0.40"), D(0)]
    short = [D("0.20"), D("0.35"), D("0.05"), D(0)]
    cash = [D("0.90"), D("1.25"), D("0.65"), D(1)]
    net_holdings = [D(1), D(1), D(1), D(0)]
    gross_holdings = [D(1), D(1), D(1)]
    return {
        "average_long_exposure": mean(long),
        "average_short_exposure": mean(short),
        "average_cash_weight": mean(cash),
        "avg_holdings": mean(net_holdings),
        "time_weighted_long_exposure": mean(long[:-1]),
        "time_weighted_short_exposure": mean(short[:-1]),
        "time_weighted_cash_weight": mean(cash[:-1]),
        "time_weighted_gross_exposure": mean([a + b for a, b in zip(long[:-1], short[:-1])]),
        "time_weighted_net_exposure": mean([a - b for a, b in zip(long[:-1], short[:-1])]),
        "time_weighted_gross_holdings": mean(gross_holdings),
    }


def mathematical_sanity_receipt() -> dict[str, bool]:
    gross, trade, borrow, outer = map(decimal, ["7.25", "0.35", "0.45", "0.20"])
    values = [D("-0.20"), D("0.10"), D("0.30")]
    pairs = [("b", D("0.2")), ("a", D("-0.1"))]
    scaled_nav = [D("100"), D("110"), D("99")]

    def toy_order_weight(items):
        return sum((D(index + 1) * value for index, (_, value) in enumerate(items)), D(0))

    return {
        "borrow_term_changes_reconciliation": gross - trade - outer != cost_reconciliation(gross, trade, borrow, outer),
        "sample_and_population_sd_differ": sample_std(values) != population_std(values),
        "toy_order_weighting_is_order_sensitive": toy_order_weight(pairs) != toy_order_weight(list(reversed(pairs))),
        "nav_level_mean_changes_under_scaling": mean(scaled_nav) != mean([value * D(10) for value in scaled_nav]),
    }


def canonical_json_sha256(value: object) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()
    return sha256(payload).hexdigest()


def serializable(value: object) -> object:
    if isinstance(value, Decimal):
        return None if not value.is_finite() else format(value, "f")
    if isinstance(value, Mapping):
        return {key: serializable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [serializable(item) for item in value]
    return value


def fixed_fixture_receipt() -> dict[str, object]:
    returns = [D(value) for value in ["0.10", "-0.20", "0.25", "-0.10", "0.05", "-0.15"]]
    nav = nav_from_returns(returns)
    times = [index * DAY_MS for index in range(len(nav))]
    cycles = [
        Cycle("closed", D("4.00"), D("0.20"), D("0.10"), D("0.08")),
        Cycle("closed", D("-2.00"), D("0.10"), D("0.20"), D("-0.04")),
        Cycle("closed", D("0.30"), D("0.20"), D("0.10"), D("0.00")),
        Cycle("boundary_closed", D("1.20"), D("0.10"), D("0.05")),
        Cycle("open_at_end", D("-0.40"), D("0.05"), D("0.05")),
    ]
    body = {
        "schema_version": "lo2cin4bt.independent_metric_oracle_fixture.v1",
        "returns": returns,
        "nav": nav,
        "performance": performance_summary(nav, times, D(365)),
        "cash_trade": cash_trade_summary(cycles, D("0.25")),
        "mathematical_sanity": mathematical_sanity_receipt(),
    }
    serial = serializable(body)
    assert isinstance(serial, dict)
    serial["fixture_sha256"] = canonical_json_sha256(serial)
    return serial
