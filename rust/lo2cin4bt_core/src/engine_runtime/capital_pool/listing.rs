//! A common UTC minute clock with a declared first in-window open per group.
//! Allocation includes every wallet from the start, even at monthly transfers.
//! An idle group has neither an observation nor a child clock tick. Never infer
//! a listing from a missing row. Pin listing evidence and group order upstream.
use super::{total, Atom, Kind, Pool, Report, Update};
use crate::engine_runtime::{
    first_breakout::{lagged_drop, Observation},
    fixed_expiry::{Action, Phase, Rule, Scheduler, Signal, Tick},
};
use serde::{Deserialize, Serialize};

const MINUTE: i64 = 60_000;
const NS_PER_MS: i64 = 1_000_000;
const SCHEMA: &str = "listed-minute-pool.v1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Group {
    /// Use the pool start for an instrument already listed before the window.
    pub first_open_ms: i64,
    pub sleeves: Vec<DropRule>,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DropRule {
    pub lag: usize,
    pub threshold: f64,
    pub hold_bars: u64,
}

#[derive(Clone, Copy)]
pub struct Minute {
    pub open_ms: i64,
    pub close_ms: i64,
    pub available_ns: i64,
    pub close: f64,
}

#[derive(Debug, PartialEq)]
pub struct SleeveStep {
    pub sleeve: usize,
    pub bar: u64,
    /// Only a completed close window produces a decision.
    pub trigger: Option<bool>,
    pub action: Option<Action>,
}

#[derive(Debug, PartialEq)]
pub struct Edge {
    pub steps: Vec<SleeveStep>,
    pub settlement: Report,
    /// Listed wallets include flat accounts. No atoms are retained by the parent.
    pub listed: Atom,
    pub prelisting_idle: Atom,
}

#[derive(Clone)]
pub struct MinutePool {
    pool: Pool,
    start_ms: i64,
    groups: Vec<Group>,
    history: Vec<Vec<Observation>>,
    clocks: Vec<Scheduler>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Saved {
    schema: String,
    start_ms: i64,
    groups: Vec<Group>,
    pool: Vec<u8>,
    history: Vec<Vec<Observation>>,
    clocks: Vec<Vec<u8>>,
}

fn ns(ms: i64) -> Result<i64, String> {
    ms.checked_mul(NS_PER_MS).ok_or("clock overflow".into())
}

impl MinutePool {
    pub fn new(seed: Atom, start_ms: i64, groups: &[Group]) -> Result<Self, String> {
        let counts: Vec<_> = groups.iter().map(|g| g.sleeves.len()).collect();
        let pool = Pool::new(seed, &counts)?;
        let mut clocks = Vec::new();
        for group in groups {
            let first = group.first_open_ms;
            ns(first)?;
            if start_ms % MINUTE != 0 || first < start_ms || first % MINUTE != 0 {
                return Err("invalid listing boundary".into());
            }
            for rule in &group.sleeves {
                lagged_drop(&[], rule.lag, MINUTE * NS_PER_MS, rule.threshold, 0)?;
                clocks.push(Scheduler::new(Rule {
                    research_delay_bars: 0,
                    wait_bars: 0,
                    hold_bars: rule.hold_bars,
                    exit_phase: Phase::Close,
                })?);
            }
        }
        ns(start_ms)?;
        Ok(Self {
            pool,
            start_ms,
            groups: groups.to_vec(),
            history: vec![Vec::new(); groups.len()],
            clocks,
        })
    }

    pub fn balances(&self) -> &[Atom] {
        self.pool.balances()
    }

    fn next_open(&self) -> Result<i64, String> {
        match self.pool.last_ms() {
            None => Ok(self.start_ms),
            Some(ms) => ms.checked_add(1).ok_or("minute clock overflow".into()),
        }
    }

    /// Consume one complete minute atomically. Supply one slot per group, None
    /// strictly before its first open. The reducer sees only the current phase
    /// and post-transfer budgets. Return no updates for a signal-only replay.
    /// Stage any external effects until both phases have succeeded.
    pub fn step(
        &mut self,
        open_ms: i64,
        rows: &[Option<Minute>],
        mut reduce: impl FnMut(Phase, &[SleeveStep], &[Atom]) -> Result<Vec<Update>, String>,
    ) -> Result<[Edge; 2], String> {
        if open_ms != self.next_open()? || rows.len() != self.groups.len() {
            return Err("missing or out-of-order pool minute".into());
        }
        let close_ms = open_ms.checked_add(MINUTE - 1).ok_or("close overflow")?;
        let mut next = self.clone();
        let mut advance = |phase: Phase, at_ms| -> Result<Edge, String> {
            let at_ns = ns(at_ms)?;
            let mut steps = Vec::new();
            let mut offset = 0;
            let mut idle = Vec::new();
            for ((group, history), row) in next.groups.iter().zip(&mut next.history).zip(rows) {
                let start = offset;
                offset += group.sleeves.len();
                if open_ms < group.first_open_ms {
                    idle.extend(start..offset);
                    if row.is_some() {
                        return Err("bar before declared listing".into());
                    }
                    continue;
                }
                let row = row.ok_or("missing listed minute")?;
                if row.open_ms != open_ms || row.close_ms != close_ms {
                    return Err("misaligned listed minute".into());
                }
                let bar = ((open_ms - group.first_open_ms) / MINUTE) as u64;
                if phase == Phase::Close {
                    history.push(Observation {
                        bar,
                        observed_ns: at_ns,
                        available_ns: row.available_ns,
                        value: Some(row.close),
                    });
                }
                for (i, rule) in group.sleeves.iter().enumerate() {
                    let sleeve = start + i;
                    let trigger = match phase {
                        Phase::Open => None,
                        Phase::Close => lagged_drop(
                            history,
                            rule.lag,
                            MINUTE * NS_PER_MS,
                            rule.threshold,
                            at_ns,
                        )?,
                    };
                    let signal = (trigger == Some(true)).then_some(Signal {
                        id: bar,
                        observed_bar: bar,
                        observed_ns: at_ns,
                        available_ns: row.available_ns,
                    });
                    let tick = Tick {
                        bar,
                        phase,
                        at_ns,
                        signal,
                    };
                    let action = next.clocks[sleeve].step(tick)?.action;
                    steps.push(SleeveStep {
                        sleeve,
                        bar,
                        trigger,
                        action,
                    });
                }
                if phase == Phase::Close && history.len() > group.max_lag() {
                    history.remove(0);
                }
            }
            let transfer = next.pool.preview_monthly(at_ms)?;
            let budgets = transfer.as_ref().map_or(next.pool.balances(), |t| &t.after);
            let updates = reduce(phase, &steps, budgets)?;

            for u in &updates {
                let step = steps
                    .iter()
                    .find(|s| s.sleeve == u.sleeve)
                    .ok_or("update to inactive sleeve")?;
                if !matches!(
                    (u.kind, step.action),
                    (Kind::Enter, Some(Action::Enter(_)))
                        | (Kind::Exit, Some(Action::Exit(_)))
                        | (Kind::Mark | Kind::Funding, _)
                ) {
                    return Err("fill without scheduled action".into());
                }
            }
            let settlement = next.pool.apply_monthly(at_ms, &updates)?;
            let mut listed: Atom = 0;
            let mut prelisting_idle: Atom = 0;
            for step in &steps {
                listed = listed
                    .checked_add(next.balances()[step.sleeve])
                    .ok_or("listed balance overflow")?;
            }
            for i in idle {
                prelisting_idle = prelisting_idle
                    .checked_add(next.balances()[i])
                    .ok_or("idle balance overflow")?;
            }
            let pnl: i128 = next.pool.0.pnl.iter().copied().map(i128::from).sum();
            if i128::from(total(next.balances())?) != i128::from(next.pool.0.seed) + pnl
                || listed.checked_add(prelisting_idle) != Some(total(next.balances())?)
            {
                return Err("listing capital reconciliation failed".into());
            }
            Ok(Edge {
                steps,
                settlement,
                listed,
                prelisting_idle,
            })
        };
        let edges = [
            advance(Phase::Open, open_ms)?,
            advance(Phase::Close, close_ms)?,
        ];
        *self = next;
        Ok(edges)
    }

    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&Saved {
            schema: SCHEMA.into(),
            start_ms: self.start_ms,
            groups: self.groups.clone(),
            pool: self.pool.checkpoint()?,
            history: self.history.clone(),
            clocks: self
                .clocks
                .iter()
                .map(Scheduler::checkpoint)
                .collect::<Result<_, _>>()?,
        })
        .map_err(|e| e.to_string())
    }

    /// As for Pool, pin the digest and ordered instrument identities separately.
    pub fn restore(
        bytes: &[u8],
        seed: Atom,
        start_ms: i64,
        groups: &[Group],
    ) -> Result<Self, String> {
        let saved: Saved = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        let mut next = Self::new(seed, start_ms, groups)?;
        let pool = Pool::restore(&saved.pool)?;
        if saved.schema != SCHEMA
            || saved.start_ms != start_ms
            || saved.groups != groups
            || pool.0.seed != seed
            || pool.0.counts != next.pool.0.counts
            || saved.history.len() != groups.len()
            || saved.clocks.len() != next.clocks.len()
        {
            return Err("incompatible listing checkpoint".into());
        }
        next.pool = pool;
        let open = next.next_open()?;
        if open < start_ms || open % MINUTE != 0 {
            return Err("invalid saved minute".into());
        }
        let mut i = 0;
        for (group, history) in groups.iter().zip(&saved.history) {
            let count = ((open - group.first_open_ms).max(0) / MINUTE) as usize;
            if history.len() != count.min(group.max_lag()) {
                return Err("incomplete saved lag window".into());
            }
            for (j, row) in history.iter().enumerate() {
                let bar = count - history.len() + j;
                let expected = ns(group.first_open_ms + (bar as i64 + 1) * MINUTE - 1)?;
                if row.bar != bar as u64 || row.observed_ns != expected {
                    return Err("invalid saved bar".into());
                }
                let rule = group.sleeves[0];
                lagged_drop(
                    &history[..=j],
                    rule.lag,
                    MINUTE * NS_PER_MS,
                    rule.threshold,
                    expected,
                )?;
            }
            for _ in &group.sleeves {
                let clock = Scheduler::restore(&saved.clocks[i])?;
                let cursor = clock.cursor().map(|t| (t.bar, t.phase, t.at_ns));
                if clock.rule() != next.clocks[i].rule()
                    || cursor != history.last().map(|r| (r.bar, Phase::Close, r.observed_ns))
                    || (count == 0 && (next.pool.0.margins[i] != 0 || next.pool.0.pnl[i] != 0))
                {
                    return Err("inconsistent listed sleeve".into());
                }
                next.clocks[i] = clock;
                i += 1;
            }
        }
        next.history = saved.history;
        Ok(next)
    }
}

impl Group {
    fn max_lag(&self) -> usize {
        self.sleeves.iter().map(|rule| rule.lag).max().unwrap()
    }
}

#[cfg(test)]
mod tests;
