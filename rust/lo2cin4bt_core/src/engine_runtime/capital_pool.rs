//! Deterministic pooling of child-account snapshots. Caller order is the
//! allocation priority: groups first, then contiguous sleeves within each group.
//! Each apply consumes one complete timestamp. Persist child results and pool
//! state atomically; carry only realized flat balances through a transfer.
use crate::cash_quantity::Atom;
use serde::{Deserialize, Serialize};

pub mod listing;

/// Monetary atoms are 10^-9 units, increment one. No float conversion.
pub const ATOMS_PER_UNIT: Atom = 1_000_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Phase {
    Mark,
    Funding,
    Fill,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Mark,
    Funding,
    Enter,
    Exit,
}
impl Kind {
    fn phase(self) -> Phase {
        match self {
            Self::Mark => Phase::Mark,
            Self::Funding => Phase::Funding,
            Self::Enter | Self::Exit => Phase::Fill,
        }
    }
}

/// Changes come from the native child reducer. Margin is the resulting
/// initial_margin, not a target. An entry into a flat sleeve cannot borrow.
#[derive(Debug, Clone, Copy)]
pub struct Update {
    pub sleeve: usize,
    pub kind: Kind,
    pub equity_delta: Atom,
    pub initial_margin: Atom,
}

#[derive(Debug, PartialEq)]
pub struct Transfer {
    pub due_ms: i64,
    pub executed_ms: i64,
    pub before: Vec<Atom>,
    pub after: Vec<Atom>,
    pub delta: Vec<Atom>,
}
#[derive(Debug, PartialEq)]
pub struct Frame {
    pub phase: Phase,
    pub nav: Atom,
    pub margin: Atom,
    pub by_group: Vec<Atom>,
    pub active_sleeves: usize,
    pub active_groups: usize,
}
#[derive(Debug, PartialEq)]
pub struct Report {
    pub transfer: Option<Transfer>,
    pub frames: Vec<Frame>,
}

fn total(values: &[Atom]) -> Result<Atom, String> {
    let sum = values.iter().map(|&v| i128::from(v)).sum::<i128>();
    sum.try_into().map_err(|_| "money overflow".into())
}

fn share(amount: Atom, count: usize, index: usize) -> Atom {
    let n = count as i64;
    amount / n + i64::from((index as i64) < amount % n)
}

fn allocate(amount: Atom, counts: &[usize]) -> Result<Vec<Atom>, String> {
    if amount <= 0 || counts.is_empty() || counts.contains(&0) {
        return Err("positive capital and nonempty groups required".into());
    }
    let size = counts
        .iter()
        .try_fold(0usize, |n, &c| n.checked_add(c))
        .ok_or("sleeve count overflow")?;
    if size as u128 > amount as u128 {
        return Err("insufficient atoms for all sleeves".into());
    }
    let mut balances = Vec::new();
    balances
        .try_reserve_exact(size)
        .map_err(|_| "sleeve capacity overflow")?;
    for (group, &count) in counts.iter().enumerate() {
        let budget = share(amount, counts.len(), group);
        if budget < count as i64 {
            return Err("empty child wallet".into());
        }
        balances.extend((0..count).map(|i| share(budget, count, i)));
    }
    if total(&balances)? != amount {
        return Err("allocation conservation failure".into());
    }
    Ok(balances)
}

const SCHEMA: &str = "capital-pool.atoms9.v1";
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct State {
    schema: String,
    counts: Vec<usize>,
    seed: Atom,
    balances: Vec<Atom>,
    margins: Vec<Atom>,
    transfers: Vec<Atom>,
    pnl: Vec<Atom>,
    last_ms: Option<i64>,
    pending: Option<i64>,
}

#[derive(Clone)]
pub struct Pool(State);

impl Pool {
    pub fn new(seed: Atom, counts: &[usize]) -> Result<Self, String> {
        let balances = allocate(seed, counts)?;
        let n = balances.len();
        Ok(Self(State {
            schema: SCHEMA.into(),
            counts: counts.to_vec(),
            seed,
            balances,
            margins: vec![0; n],
            transfers: vec![0; n],
            pnl: vec![0; n],
            last_ms: None,
            pending: None,
        }))
    }
    pub fn balances(&self) -> &[Atom] {
        &self.0.balances
    }
    pub fn net_transfers(&self) -> &[Atom] {
        &self.0.transfers
    }
    pub fn pending_due(&self) -> Option<i64> {
        self.0.pending
    }
    pub fn last_ms(&self) -> Option<i64> {
        self.0.last_ms
    }

    /// Next UTC month boundary after the last consumed tick. During deferral
    /// an earlier mandatory flat-account edge takes precedence.
    pub fn next_monthly_edge(&self) -> Result<Option<i64>, String> {
        let Some(previous) = self.last_ms() else {
            return Ok(None);
        };
        let due = next_utc_month(previous)?;
        Ok(Some(
            self.next_transfer_ms().map_or(due, |flat| flat.min(due)),
        ))
    }

    fn monthly_due(&self, at_ms: i64) -> Result<bool, String> {
        // The initial allocation has already been performed by new(). The
        // first call establishes the start instant, even at a month boundary.
        next_utc_month(at_ms)?;
        let Some(previous) = self.last_ms() else {
            return Ok(false);
        };
        let due = next_utc_month(previous)?;
        if at_ms > due {
            return Err("missed UTC month boundary".into());
        }
        Ok(at_ms == due)
    }

    /// Sizing and settlement must use the same pre-entry distribution.
    pub fn preview_monthly(&self, at_ms: i64) -> Result<Option<Transfer>, String> {
        self.preview(at_ms, self.monthly_due(at_ms)?)
    }

    /// Submit the initial clock tick, each mandatory edge and every complete
    /// timestamp of child updates. Missing edges fail without mutating state.
    pub fn apply_monthly(&mut self, at_ms: i64, updates: &[Update]) -> Result<Report, String> {
        self.apply(at_ms, self.monthly_due(at_ms)?, updates)
    }

    /// A deferred transfer runs exactly 1 ms after the last exit. A sparse
    /// event driver must insert this clock edge even when it has no fills.
    pub fn next_transfer_ms(&self) -> Option<i64> {
        self.0.pending?;
        if self.0.margins.iter().any(|&m| m != 0) {
            return None;
        }
        self.0.last_ms?.checked_add(1)
    }

    /// Check the boundary before any same-time entries are sized. A due
    /// timestamp comes from the caller's UTC schedule, never from future legs.
    pub fn preview(&self, at_ms: i64, due: bool) -> Result<Option<Transfer>, String> {
        let s = &self.0;
        if s.last_ms.is_some_and(|t| at_ms <= t) || (due && s.pending.is_some()) {
            return Err("duplicate, reversed or overlapping pool boundary".into());
        }
        let Some(due_ms) = s.pending.or(due.then_some(at_ms)) else {
            return Ok(None);
        };
        if s.margins.iter().any(|&m| m != 0) {
            return Ok(None);
        }
        if self
            .next_transfer_ms()
            .is_some_and(|expected| at_ms != expected)
        {
            return Err("missed deferred transfer edge".into());
        }
        let after = allocate(total(&s.balances)?, &s.counts)?;
        let delta: Vec<_> = after.iter().zip(&s.balances).map(|(a, b)| a - b).collect();
        if total(&delta)? != 0 {
            return Err("unbalanced transfer".into());
        }
        Ok(Some(Transfer {
            due_ms,
            executed_ms: at_ms,
            before: s.balances.clone(),
            after,
            delta,
        }))
    }

    pub fn apply(&mut self, at_ms: i64, due: bool, updates: &[Update]) -> Result<Report, String> {
        let transfer = self.preview(at_ms, due)?;
        let mut next = self.0.clone();
        if let Some(receipt) = &transfer {
            next.balances.clone_from(&receipt.after);
            for (net, &delta) in next.transfers.iter_mut().zip(&receipt.delta) {
                *net = net.checked_add(delta).ok_or("transfer overflow")?;
            }
            next.pending = None;
        } else if due {
            next.pending = Some(at_ms);
        }
        let mut sorted = updates.to_vec();
        sorted.sort_unstable_by_key(|u| (u.kind.phase(), u.sleeve));
        let mut frames = Vec::new();
        for group in sorted.chunk_by(|a, b| a.kind.phase() == b.kind.phase()) {
            let mut last = None;
            for &u in group {
                if last == Some(u.sleeve) {
                    return Err("duplicate sleeve in phase".into());
                }
                next.update(u)?;
                last = Some(u.sleeve);
            }
            frames.push(next.frame(group[0].kind.phase())?);
        }
        next.last_ms = Some(at_ms);
        if next.pending.is_some() && at_ms == i64::MAX {
            return Err("no remaining transfer clock".into());
        }
        self.0 = next;
        Ok(Report { transfer, frames })
    }
    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&self.0).map_err(|e| e.to_string())
    }
    /// The owner must also pin the checkpoint digest and sleeve identities.
    pub fn restore(bytes: &[u8]) -> Result<Self, String> {
        let state: State = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let n = state.balances.len();
        if state.schema != SCHEMA
            || state
                .counts
                .iter()
                .try_fold(0usize, |a, &b| a.checked_add(b))
                != Some(n)
            || state.margins.len() != n
            || state.transfers.len() != n
            || state.pnl.len() != n
            || state
                .pending
                .is_some_and(|d| state.last_ms.is_none_or(|at| at < d || at == i64::MAX))
            || total(&state.transfers)? != 0
        {
            return Err("invalid pool checkpoint".into());
        }
        for (i, seed) in allocate(state.seed, &state.counts)?.into_iter().enumerate() {
            if i128::from(seed) + i128::from(state.transfers[i]) + i128::from(state.pnl[i])
                != i128::from(state.balances[i])
                || state.balances[i] <= 0
                || state.margins[i] < 0
                || (state.last_ms.is_none()
                    && (state.transfers[i] != 0 || state.pnl[i] != 0 || state.margins[i] != 0))
            {
                return Err("invalid child equity reconciliation".into());
            }
        }
        state.frame(Phase::Mark)?;
        Ok(Self(state))
    }
}

impl State {
    fn update(&mut self, u: Update) -> Result<(), String> {
        let i = u.sleeve;
        let margin = self.margins.get_mut(i).ok_or("unknown sleeve")?;
        let next = self.balances[i]
            .checked_add(u.equity_delta)
            .ok_or("balance overflow")?;
        if next <= 0
            || u.initial_margin < 0
            || !match u.kind {
                Kind::Enter => {
                    *margin == 0
                        && u.initial_margin > 0
                        && u.initial_margin <= next
                        && u.equity_delta <= 0
                }
                Kind::Exit => *margin > 0 && u.initial_margin == 0,
                Kind::Mark | Kind::Funding => *margin > 0 && u.initial_margin > 0,
            }
        {
            return Err("invalid child transition or insufficient capital".into());
        }
        self.balances[i] = next;
        self.pnl[i] = self.pnl[i]
            .checked_add(u.equity_delta)
            .ok_or("child change overflow")?;
        *margin = u.initial_margin;
        Ok(())
    }

    fn frame(&self, phase: Phase) -> Result<Frame, String> {
        let nav = total(&self.balances)?;
        let margin = total(&self.margins)?;
        if nav <= 0 || margin > nav {
            return Err("parent exceeds 1x exposure".into());
        }
        let mut by_group = Vec::with_capacity(self.counts.len());
        let mut start = 0;
        let mut active_groups = 0;
        for &count in &self.counts {
            let end = start + count;
            by_group.push(total(&self.balances[start..end])?);
            active_groups += usize::from(self.margins[start..end].iter().any(|&m| m > 0));
            start = end;
        }
        Ok(Frame {
            phase,
            nav,
            margin,
            by_group,
            active_sleeves: self.margins.iter().filter(|&&m| m > 0).count(),
            active_groups,
        })
    }
}

fn next_utc_month(ms: i64) -> Result<i64, String> {
    use chrono::{DateTime, Datelike, Months, Utc};
    DateTime::<Utc>::from_timestamp_millis(ms)
        .and_then(|t| t.date_naive().with_day(1))
        .and_then(|day| day.checked_add_months(Months::new(1)))
        .and_then(|day| day.and_hms_opt(0, 0, 0))
        .map(|time| time.and_utc().timestamp_millis())
        .ok_or_else(|| "invalid UTC pool clock".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use Kind::*;
    fn event(sleeve: usize, kind: Kind, delta: Atom, margin: Atom) -> Update {
        Update {
            sleeve,
            kind,
            equity_delta: delta,
            initial_margin: margin,
        }
    }
    fn resume(p: &Pool) -> Pool {
        Pool::restore(&p.checkpoint().unwrap()).unwrap()
    }

    fn midnight(iso: &str) -> i64 {
        chrono::NaiveDate::parse_from_str(iso, "%Y-%m-%d")
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc()
            .timestamp_millis()
    }

    #[test]
    fn utc_monthly_boundaries_cannot_be_skipped_or_repeated() {
        let mut pool = Pool::new(200, &[2]).unwrap();
        let jan = midnight("2024-01-01");
        let feb = midnight("2024-02-01");
        let mar = midnight("2024-03-01");
        assert!(pool.apply_monthly(jan - 1, &[]).unwrap().transfer.is_none());
        assert_eq!(pool.next_monthly_edge().unwrap(), Some(jan));
        assert!(pool.apply_monthly(jan + 1, &[]).is_err());
        assert_eq!(pool.last_ms(), Some(jan - 1));
        assert_eq!(
            pool.apply_monthly(jan, &[])
                .unwrap()
                .transfer
                .unwrap()
                .due_ms,
            jan
        );
        assert!(pool.apply_monthly(jan, &[]).is_err());
        assert_eq!(pool.next_monthly_edge().unwrap(), Some(feb));
        pool.apply_monthly(feb, &[]).unwrap();
        assert_eq!(resume(&pool).next_monthly_edge().unwrap(), Some(mar));
        assert!(pool.apply_monthly(mar - 1, &[]).unwrap().transfer.is_none());
    }

    #[test]
    fn monthly_exit_resumes_before_the_next_entry() {
        let mut pool = Pool::new(200, &[2]).unwrap();
        let due = midnight("2025-06-01");
        pool.apply_monthly(due - 60000, &[event(0, Enter, -1, 80)])
            .unwrap();
        assert!(pool
            .apply_monthly(due, &[event(0, Exit, 21, 0)])
            .unwrap()
            .transfer
            .is_none());
        let mut pool = resume(&pool);
        assert_eq!(pool.next_monthly_edge().unwrap(), Some(due + 1));
        assert!(pool.apply_monthly(due + 2, &[]).is_err());
        let preview = pool.preview_monthly(due + 1).unwrap().unwrap();
        assert_eq!(preview.after, [110, 110]);
        let report = pool
            .apply_monthly(due + 1, &[event(1, Enter, -1, 90)])
            .unwrap();
        assert_eq!(report.transfer, Some(preview));
        assert_eq!(pool.balances(), [110, 109]);
    }

    #[test]
    fn eleven_sleeves_cover_the_entire_flat_calendar_and_restarts() {
        let mut pool = Pool::new(100_000 * ATOMS_PER_UNIT, &[2, 3, 3, 3]).unwrap();
        assert!(pool.apply_monthly(i64::MAX, &[]).is_err());
        assert!(pool
            .apply_monthly(midnight("2020-09-14"), &[])
            .unwrap()
            .transfer
            .is_none());
        let mut count = 0;
        while let Some(edge) = pool.next_monthly_edge().unwrap() {
            if edge >= midnight("2026-12-01") {
                break;
            }
            let mut restarted = resume(&pool);
            let actual = pool.apply_monthly(edge, &[]).unwrap();
            assert_eq!(actual, restarted.apply_monthly(edge, &[]).unwrap());
            assert_eq!(actual.transfer.unwrap().delta, [0; 11]);
            count += 1;
        }
        assert_eq!(count, 74);
    }

    #[test]
    fn exact_two_level_remainders_in_declared_order() {
        let p = Pool::new(100_000 * ATOMS_PER_UNIT, &[2, 3, 3, 3]).unwrap();
        assert_eq!(
            p.balances(),
            &[
                12_500_000_000_000,
                12_500_000_000_000,
                8_333_333_333_334,
                8_333_333_333_333,
                8_333_333_333_333,
                8_333_333_333_334,
                8_333_333_333_333,
                8_333_333_333_333,
                8_333_333_333_334,
                8_333_333_333_333,
                8_333_333_333_333
            ]
        );
        assert_eq!(
            Pool::new(43, &[2, 3, 3, 3]).unwrap().balances(),
            &[6, 5, 4, 4, 3, 4, 4, 3, 4, 3, 3]
        );
        assert_eq!(Pool::new(11, &[2]).unwrap().balances(), &[6, 5]);
        assert_eq!(
            Pool::new(i64::MAX, &[2])
                .unwrap()
                .balances()
                .iter()
                .sum::<i64>(),
            i64::MAX
        );
    }

    #[test]
    fn delayed_transfer_follows_chained_positions_then_precedes_new_entry() {
        let mut p = Pool::new(200, &[2]).unwrap();
        p.apply(1, false, &[event(0, Enter, -1, 80)]).unwrap();
        p.apply(100, true, &[]).unwrap();
        assert_eq!(p.pending_due(), Some(100));
        assert!(p.preview(150, false).unwrap().is_none());
        p.apply(150, false, &[event(1, Enter, -1, 70)]).unwrap();
        let mut p = resume(&p);
        p.apply(199, false, &[event(0, Exit, 21, 0)]).unwrap();
        assert!(p.preview(200, false).unwrap().is_none());
        p.apply(299, false, &[event(1, Exit, -9, 0)]).unwrap();
        let mut p = resume(&p);
        assert!(p.apply(301, false, &[]).is_err());
        let move_at_open = p.preview(300, false).unwrap().unwrap();
        assert_eq!(move_at_open.before, [120, 90]);
        assert_eq!(move_at_open.after, [105, 105]);
        assert_eq!(move_at_open.delta, [-15, 15]);
        assert_eq!((move_at_open.due_ms, move_at_open.executed_ms), (100, 300));
        let report = p.apply(300, false, &[event(1, Enter, -1, 100)]).unwrap();
        assert_eq!(report.transfer, Some(move_at_open));
        assert_eq!(p.balances(), [105, 104]);
        assert_eq!(p.net_transfers(), [-15, 15]);
        assert_eq!(p.pending_due(), None);
        let mut p = resume(&p);
        assert!(p.apply(300, false, &[]).is_err());
    }

    #[test]
    fn equal_timestamp_mark_funding_fill_then_aggregate_and_order_invariance() {
        let mut a = Pool::new(200, &[2]).unwrap();
        a.apply(0, false, &[event(0, Enter, 0, 90), event(1, Enter, 0, 90)])
            .unwrap();
        let mut b = resume(&a);
        let mut events = [
            event(0, Exit, -1, 0),
            event(0, Funding, -2, 90),
            event(1, Mark, 25, 90),
            event(0, Mark, -25, 90),
        ];
        let result = a.apply(1, true, &events).unwrap();
        events.reverse();
        assert_eq!(b.apply(1, true, &events).unwrap(), result);
        assert_eq!(a.checkpoint().unwrap(), b.checkpoint().unwrap());
        assert_eq!(
            result
                .frames
                .iter()
                .map(|f| (f.phase, f.nav, f.margin))
                .collect::<Vec<_>>(),
            [
                (Phase::Mark, 200, 180),
                (Phase::Funding, 198, 180),
                (Phase::Fill, 197, 90)
            ]
        );
        assert_eq!(a.pending_due(), Some(1));
        assert_eq!(a.balances(), [72, 125]);
    }

    #[test]
    fn repeated_full_pool_rebalances_are_conservative_across_restarts() {
        let mut p = Pool::new(100_000 * ATOMS_PER_UNIT, &[2, 3, 3, 3]).unwrap();
        for n in 0..74 {
            let i = n as usize % 11;
            p.apply(n * 1_000_000, false, &[event(i, Enter, -1, 10)])
                .unwrap();
            let due = n * 1_000_000 + 1;
            let delay = if n == 35 { 720_000 } else { 0 };
            if delay > 0 {
                p.apply(due, true, &[]).unwrap();
                p.apply(due + delay - 1, false, &[event(i, Exit, 3, 0)])
                    .unwrap();
            } else {
                p.apply(due, false, &[event(i, Exit, 3, 0)]).unwrap();
            }
            let due = if delay > 0 { due } else { due + 1 };
            let receipt = p
                .apply(due + delay, delay == 0, &[])
                .unwrap()
                .transfer
                .unwrap();
            assert_eq!(receipt.delta.iter().sum::<i64>(), 0);
            assert_eq!(receipt.executed_ms - receipt.due_ms, delay);
            assert_eq!(p.net_transfers().iter().sum::<i64>(), 0);
            assert_eq!(
                p.balances().iter().sum::<i64>(),
                100_000 * ATOMS_PER_UNIT + 2 * (n + 1)
            );
            p = resume(&p);
        }
    }

    #[test]
    fn bad_inputs_and_duplicate_phase_abort_the_whole_timestamp() {
        for counts in [vec![], vec![0], vec![1, 0], vec![usize::MAX, 1]] {
            assert!(Pool::new(100, &counts).is_err());
        }
        assert!(Pool::new(2, &[2, 1]).is_err());
        let mut p = Pool::new(100, &[2]).unwrap();
        let fresh = p.checkpoint().unwrap();
        for events in [
            vec![event(0, Enter, 0, 51)],
            vec![event(0, Exit, 0, 0)],
            vec![event(0, Funding, 1, 1)],
            vec![event(2, Enter, 0, 5)],
            vec![event(0, Enter, 0, 1), event(0, Enter, 0, 1)],
            vec![event(0, Enter, -50, 1)],
            vec![event(0, Enter, i64::MAX, 1)],
            vec![event(1, Enter, 0, -1)],
        ] {
            assert!(p.apply(0, true, &events).is_err());
            assert_eq!(fresh, p.checkpoint().unwrap());
        }
        p.apply(0, false, &[event(0, Enter, 0, 48)]).unwrap();
        let active = p.checkpoint().unwrap();
        assert!(p.apply(1, true, &[event(0, Mark, 0, 101)]).is_err());
        assert_eq!(active, p.checkpoint().unwrap());
        p.apply(1, true, &[]).unwrap();
        assert!(p.apply(2, true, &[]).is_err());
        let mut bad: serde_json::Value = serde_json::from_slice(&p.checkpoint().unwrap()).unwrap();
        bad["balances"][0] = serde_json::json!(5);
        assert!(Pool::restore(&serde_json::to_vec(&bad).unwrap()).is_err());
    }
}
