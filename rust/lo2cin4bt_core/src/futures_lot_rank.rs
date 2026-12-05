//! Exact lot allocation and point-in-time formation for unified target intents.
use std::collections::{BTreeMap, BTreeSet};

pub(crate) type Atom = i128;
type Error = &'static str;
const OVERFLOW: Error = "lot arithmetic overflow";

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(crate) struct LotId {
    pub wallet: String,
    pub instrument: String,
    pub strategy: String,
    pub formation_period: i64,
    pub lot_id: String,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) struct Lot {
    pub quantity: Atom,
    pub expires_ns: i64,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct LotAllocation {
    pub id: LotId,
    pub expired: bool,
    pub internal_atoms: Atom,
    pub external_atoms: Atom,
    pub fee_atoms: Atom,
    pub closing_quantity: Atom,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct NettedOrder {
    pub wallet: String,
    pub instrument: String,
    pub quantity: Atom,
    changes: Vec<Change>,
    new_expiries: BTreeMap<LotId, i64>,
}

#[derive(Debug, Eq, PartialEq)]
struct Change {
    id: LotId,
    opening: Atom,
    delta: Atom,
    expired: bool,
}

/// Resolve expiry before considering targets, then net signed changes per wallet/instrument.
pub(crate) fn plan_orders(
    cutoff_ns: i64,
    positions: &BTreeMap<LotId, Lot>,
    targets: &BTreeMap<LotId, Lot>,
) -> Result<Vec<NettedOrder>, Error> {
    let mut groups = BTreeMap::<_, NettedOrder>::new();
    let keys: BTreeSet<_> = positions.keys().chain(targets.keys()).collect();
    for id in keys {
        if [&id.wallet, &id.instrument, &id.strategy, &id.lot_id]
            .iter()
            .any(|key| key.is_empty())
        {
            return Err("missing lot identity");
        }
        let prior = positions.get(id);
        let expired = prior.is_some_and(|lot| lot.expires_ns <= cutoff_ns);
        let target = targets.get(id);
        if target.is_some_and(|lot| lot.expires_ns <= cutoff_ns)
            || (expired && target.is_some())
            || prior
                .zip(target)
                .is_some_and(|(a, b)| a.expires_ns != b.expires_ns)
        {
            return Err("ineligible lot expiry");
        }
        let opening = prior.map_or(0, |lot| lot.quantity);
        let desired = if expired {
            0
        } else {
            target.map_or(opening, |lot| lot.quantity)
        };
        let delta = desired.checked_sub(opening).ok_or(OVERFLOW)?;
        if delta == 0 {
            continue;
        }
        let key = (id.wallet.clone(), id.instrument.clone());
        let group = groups.entry(key.clone()).or_insert_with(|| NettedOrder {
            wallet: key.0,
            instrument: key.1,
            quantity: 0,
            changes: vec![],
            new_expiries: BTreeMap::new(),
        });
        group.quantity = group.quantity.checked_add(delta).ok_or(OVERFLOW)?;
        group.changes.push(Change {
            id: id.clone(),
            opening,
            delta,
            expired,
        });
    }
    Ok(groups.into_values().collect())
}

fn checked_sum(values: impl IntoIterator<Item = Atom>) -> Result<Atom, Error> {
    values
        .into_iter()
        .try_fold(0_i128, |sum, n| sum.checked_add(n).ok_or(OVERFLOW))
}

/// Integer largest remainder, tied by the full ordered lot key.
#[derive(Clone, Copy)]
struct AllocationMagnitude(u128);

impl TryFrom<Atom> for AllocationMagnitude {
    type Error = Error;

    fn try_from(atoms: Atom) -> Result<Self, Error> {
        u128::try_from(atoms).map(Self).map_err(|_| "invalid lot allocation")
    }
}

fn apportion(total: Atom, weights: &[Atom]) -> Result<Vec<Atom>, Error> {
    let total_magnitude = AllocationMagnitude::try_from(total)?;
    let magnitudes = weights.iter().copied().map(AllocationMagnitude::try_from)
        .collect::<Result<Vec<_>, _>>()?;
    let sum = checked_sum(weights.iter().copied())?;
    if total == 0 {
        return Ok(vec![0; weights.len()]);
    }
    if total < 0 || sum <= 0 {
        return Err("invalid lot allocation");
    }
    let mut amounts = Vec::with_capacity(weights.len());
    let mut remainders = Vec::with_capacity(weights.len());
    for (index, weight) in magnitudes.iter().enumerate() {
        let numerator = total_magnitude.0.checked_mul(weight.0)
            .and_then(|value| Atom::try_from(value).ok()).ok_or(OVERFLOW)?;
        amounts.push(numerator / sum);
        remainders.push((std::cmp::Reverse(numerator % sum), index));
    }
    remainders.sort_unstable();
    let tail = total
        .checked_sub(checked_sum(amounts.iter().copied())?)
        .ok_or(OVERFLOW)?;
    let tail = usize::try_from(tail).map_err(|_| OVERFLOW)?;
    if tail > remainders.len() {
        return Err("lot allocation remainder");
    }
    for (_, index) in remainders.into_iter().take(tail) {
        amounts[index] = amounts[index].checked_add(1).ok_or(OVERFLOW)?;
    }
    Ok(amounts)
}

#[test]
fn s2_property_partial_lot_and_fee_allocation() {
    assert!(apportion(3, &[-1, 3]).is_err());
    crate::invariant_property_tests::cases("partial_lots", |case, rng| {
        let ids: Vec<_> = (0..3).map(|index| LotId {
            wallet: "wallet".into(), instrument: "future".into(), strategy: "strategy".into(),
            formation_period: 1, lot_id: index.to_string(),
        }).collect();
        let first = 1 + rng.below(10_000) as Atom;
        let quantities = [first, 1 + rng.below(10_000) as Atom, 1 + rng.below(10_000) as Atom];
        let sign = if case % 2 == 0 { 1 } else { -1 };
        let positions = BTreeMap::from([(ids[0].clone(), Lot { quantity: -first * sign, expires_ns: 10 })]);
        let targets: BTreeMap<_, _> = ids.iter().skip(1).zip(quantities.iter().skip(1)).map(|(id, quantity)| {
            (id.clone(), Lot { quantity: quantity * sign, expires_ns: 100 })
        }).collect();
        let orders = plan_orders(10, &positions, &targets).unwrap();
        let amount = 1 + rng.below(orders[0].quantity.unsigned_abs() as u64) as Atom;
        let fee = 1 + rng.below(10_000) as Atom;
        let result = orders[0].allocate(amount * sign, fee).unwrap();
        assert_eq!(result.iter().map(|row| row.external_atoms).sum::<Atom>(), amount * sign);
        assert_eq!(result.iter().map(|row| row.fee_atoms).sum::<Atom>(), fee);
        assert_eq!(result[0].external_atoms.abs(), first.min(amount));
        for (row, bound) in result.iter().zip(quantities) {
            assert!(row.external_atoms.abs() <= bound && row.fee_atoms >= 0);
        }
        assert!(orders[0].allocate(amount * sign, -fee).is_err());
    });
}

fn apportion_expiring_first(
    total: Atom,
    weights: &[Atom],
    changes: &[Change],
) -> Result<Vec<Atom>, Error> {
    let expiring: Vec<_> = weights
        .iter()
        .zip(changes)
        .map(|(n, change)| if change.expired { *n } else { 0 })
        .collect();
    let surviving: Vec<_> = weights
        .iter()
        .zip(&expiring)
        .map(|(n, expiry)| n - expiry)
        .collect();
    let first = total.min(checked_sum(expiring.iter().copied())?);
    let exits = apportion(first, &expiring)?;
    let other = apportion(total - first, &surviving)?;
    Ok(exits
        .into_iter()
        .zip(other)
        .map(|(exit, live)| exit + live)
        .collect())
}

impl NettedOrder {
    pub(crate) fn bind_new_expiries(&mut self, next: &BTreeMap<LotId, Lot>) {
        self.new_expiries
            .extend(next.iter().map(|(id, lot)| (id.clone(), lot.expires_ns)));
    }

    pub(crate) fn expiry(&self, id: &LotId) -> Option<i64> {
        self.new_expiries.get(id).copied()
    }

    /// Cross simultaneous opposing intents internally. Charge fees only to
    /// allocations of the actual exchange fill, including partial fills.
    pub(crate) fn allocate(
        &self,
        fill_atoms: Atom,
        fee_atoms: Atom,
    ) -> Result<Vec<LotAllocation>, Error> {
        let absolute = |value: Atom| value.checked_abs().ok_or(OVERFLOW);
        let fill = absolute(fill_atoms)?;
        if (fill != 0 && fill_atoms.signum() != self.quantity.signum())
            || fill > absolute(self.quantity)?
            || fee_atoms < 0
            || (fill == 0 && fee_atoms != 0)
        {
            return Err("fill outside net order");
        }
        let mut buy = vec![0; self.changes.len()];
        let mut sell = vec![0; self.changes.len()];
        for (i, change) in self.changes.iter().enumerate() {
            if change.delta > 0 {
                buy[i] = change.delta;
            } else {
                sell[i] = absolute(change.delta)?;
            }
        }
        let cross = checked_sum(buy.iter().copied())?.min(checked_sum(sell.iter().copied())?);
        let inside_buy = apportion_expiring_first(cross, &buy, &self.changes)?;
        let inside_sell = apportion_expiring_first(cross, &sell, &self.changes)?;
        let outstanding: Vec<_> = if self.quantity >= 0 {
            buy.iter()
                .zip(&inside_buy)
                .map(|(cap, inside)| cap - inside)
                .collect()
        } else {
            sell.iter()
                .zip(&inside_sell)
                .map(|(cap, inside)| cap - inside)
                .collect()
        };
        let outside = apportion_expiring_first(fill, &outstanding, &self.changes)?;
        let fees = apportion(fee_atoms, &outside)?;
        let allocations = self
            .changes
            .iter()
            .enumerate()
            .map(|(i, change)| {
                let internal = inside_buy[i] - inside_sell[i];
                let external = outside[i]
                    .checked_mul(fill_atoms.signum())
                    .ok_or(OVERFLOW)?;
                let closing = change
                    .opening
                    .checked_add(internal)
                    .and_then(|n| n.checked_add(external))
                    .ok_or(OVERFLOW)?;
                Ok(LotAllocation {
                    id: change.id.clone(),
                    expired: change.expired,
                    internal_atoms: internal,
                    external_atoms: external,
                    fee_atoms: fees[i],
                    closing_quantity: closing,
                })
            })
            .collect::<Result<Vec<_>, Error>>()?;
        if checked_sum(allocations.iter().map(|x| x.internal_atoms))? != 0
            || checked_sum(allocations.iter().map(|x| x.external_atoms))? != fill_atoms
            || checked_sum(allocations.iter().map(|x| x.fee_atoms))? != fee_atoms
        {
            return Err("lot allocation does not reconcile");
        }
        Ok(allocations)
    }
}

#[derive(Clone, Debug, serde::Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NavObservation {
    pub strategy: String,
    pub formation_period: i64,
    pub nav_atoms: Atom,
    pub source_ns: i64,
    pub available_ns: i64,
}

/// Rank only the declared previous formation. Other periods cannot become
/// input even if they incorrectly claim an earlier publication timestamp.
pub(crate) fn rank_previous(
    schedule: &[i64],
    formation: i64,
    cutoff_ns: i64,
    universe: &BTreeSet<String>,
    count: usize,
    observations: &[NavObservation],
) -> Result<Vec<String>, Error> {
    if schedule.windows(2).any(|pair| pair[0] >= pair[1])
        || count == 0
        || count > universe.len()
        || universe.iter().any(String::is_empty)
    {
        return Err("invalid ranking contract");
    }
    let index = schedule
        .binary_search(&formation)
        .map_err(|_| "unknown formation")?;
    let previous = *index
        .checked_sub(1)
        .and_then(|i| schedule.get(i))
        .ok_or("missing previous formation")?;
    let mut known = BTreeMap::new();
    for row in observations
        .iter()
        .filter(|row| row.formation_period == previous && universe.contains(&row.strategy))
    {
        crate::unified_target_intent::validate_clock(
            row.source_ns,
            row.available_ns,
            crate::unified_target_intent::ExecutionAt::Instant(cutoff_ns),
            false,
        )?;
        if row.nav_atoms <= 0 || known.insert(row.strategy.as_str(), row.nav_atoms).is_some() {
            return Err("invalid or duplicate previous NAV");
        }
    }
    if known.len() != universe.len() {
        return Err("missing previous sealed NAV");
    }
    let mut sorted: Vec<_> = known.into_iter().collect();
    sorted.sort_unstable_by(|(k1, a), (k2, b)| b.cmp(a).then_with(|| k1.cmp(k2)));
    Ok(sorted
        .into_iter()
        .take(count)
        .map(|(id, _)| id.to_owned())
        .collect())
}

/// A rebalance tolerance belongs to one independently drifting sleeve.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DriftSleeve {
    pub target_microweight: i64,
    pub actual_microweight: i64,
    pub tolerance_microweight: i64,
}

const ONE: i128 = 1_000_000;

impl DriftSleeve {
    /// Positive gross growth factors at a common exact scale. Return the
    /// deviation measured before any reset, then retain the next state.
    pub(crate) fn observe(
        &mut self,
        growth_left: i64,
        growth_right: i64,
        source_ns: i64,
        available_ns: i64,
        cutoff_ns: i64,
    ) -> Result<i64, Error> {
        use crate::unified_target_intent::{validate_clock, ExecutionAt};
        validate_clock(
            source_ns,
            available_ns,
            ExecutionAt::Instant(cutoff_ns),
            false,
        )?;
        let actual = i128::from(self.actual_microweight);
        let target = i128::from(self.target_microweight);
        if !(0..=ONE).contains(&actual)
            || !(0..=ONE).contains(&target)
            || !(0..=ONE).contains(&i128::from(self.tolerance_microweight))
            || growth_left <= 0
            || growth_right <= 0
        {
            return Err("invalid drift sleeve");
        }
        let left = actual
            .checked_mul(i128::from(growth_left))
            .ok_or(OVERFLOW)?;
        let right = (ONE - actual)
            .checked_mul(i128::from(growth_right))
            .ok_or(OVERFLOW)?;
        let sum = left.checked_add(right).ok_or(OVERFLOW)?;
        let drifted = left
            .checked_mul(ONE)
            .and_then(|v| v.checked_add(sum / 2))
            .ok_or(OVERFLOW)?
            / sum;
        let deviation = i64::try_from(drifted - target).map_err(|_| OVERFLOW)?;
        self.actual_microweight = if deviation.unsigned_abs() > self.tolerance_microweight as u64 {
            self.target_microweight
        } else {
            i64::try_from(drifted).map_err(|_| OVERFLOW)?
        };
        Ok(deviation)
    }
}

#[derive(Clone, Copy, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct TimedDeviation {
    pub atoms: i64,
    pub source_ns: i64,
    pub available_ns: i64,
}

/// On the first session of a month, use the specified completed lag.
/// During the last N official sessions, use the currently available value.
pub(crate) fn calendar_deviation(
    calendar: &crate::exchange_calendar::ExchangeCalendar,
    session: chrono::NaiveDate,
    last_sessions: usize,
    lag_sessions: usize,
    cutoff_ns: i64,
    history: &BTreeMap<chrono::NaiveDate, TimedDeviation>,
) -> Result<Option<i64>, Error> {
    use crate::calendar_schedule::Period;
    use crate::unified_target_intent::{validate_clock, ExecutionAt};
    if !calendar.is_trading_day(session)
        || last_sessions == 0
        || last_sessions > 31
        || lag_sessions == 0
        || lag_sessions > 366
    {
        return Err("invalid monthly deviation window");
    }
    let month = Period::Month.start(session);
    let earlier_session_this_month = (0..31)
        .map_while(|i| month.checked_add_days(chrono::Days::new(i)))
        .take_while(|day| *day < session)
        .any(|day| calendar.is_trading_day(day));
    let selected = if !earlier_session_this_month {
        let mut lagged = session;
        for _ in 0..lag_sessions {
            lagged = lagged.pred_opt().ok_or("missing lagged session")?;
            while !calendar.is_trading_day(lagged) {
                lagged = lagged.pred_opt().ok_or("missing lagged session")?;
            }
        }
        lagged
    } else {
        let later_sessions = (1..=31)
            .map_while(|i| session.checked_add_days(chrono::Days::new(i)))
            .take_while(|day| Period::Month.start(*day) == month)
            .filter(|day| calendar.is_trading_day(*day))
            .count();
        if later_sessions >= last_sessions {
            return Ok(None);
        }
        session
    };
    let row = history
        .get(&selected)
        .ok_or("missing required as-of deviation")?;
    validate_clock(
        row.source_ns,
        row.available_ns,
        ExecutionAt::Instant(cutoff_ns),
        false,
    )?;
    Ok(Some(row.atoms))
}

pub(crate) fn opposite_hedge(deviation_atoms: Atom) -> (i64, i64) {
    let direction = deviation_atoms.signum() as i64;
    (-direction, direction)
}

#[cfg(test)]
#[path = "futures_lot_rank_tests.rs"]
mod tests;
