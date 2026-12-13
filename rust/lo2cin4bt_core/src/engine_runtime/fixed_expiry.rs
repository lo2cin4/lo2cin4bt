//! Fixed-expiry simulation for one ordered bar stream. The caller supplies
//! first-trigger events from the point-in-time signal layer, not target orders.
//! Persist a successful step together with its downstream effects atomically.
use serde::{Deserialize, Serialize};

#[derive(Debug, Copy, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Phase {
    Open,
    Close,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FixedExpiry {
    /// Additional research assumption in complete bars, not publication proof.
    pub research_delay_bars: u64,
    pub wait_bars: u64,
    /// Number of held bars, counting the entry bar.
    pub hold_bars: u64,
    pub exit_phase: Phase,
}

/// Retain the original public name for existing Rust callers and checkpoints.
pub use FixedExpiry as Rule;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Signal {
    /// Strictly increasing source sequence, including ignored signals.
    pub id: u64,
    pub observed_bar: u64,
    pub observed_ns: i64,
    pub available_ns: i64,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tick {
    pub bar: u64,
    pub phase: Phase,
    pub at_ns: i64,
    pub signal: Option<Signal>,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Action {
    Enter(u64),
    Exit(u64),
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Disposition {
    None,
    DuplicateTick,
    IgnoredBusy,
    Scheduled,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct Step {
    pub action: Option<Action>,
    pub signal: Disposition,
}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum Position {
    Flat,
    Waiting {
        signal_id: u64,
        entry_bar: u64,
        exit_bar: u64,
    },
    Holding {
        signal_id: u64,
        exit_bar: u64,
    },
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Schedule {
    source: Signal,
    entry_bar: u64,
    exit_bar: u64,
}

impl FixedExpiry {
    pub fn validate(self) -> Result<(), String> {
        if self.hold_bars == 0 {
            return Err("holding period must be positive".into());
        }
        Ok(())
    }

    fn schedule(self, source: Signal) -> Result<Schedule, String> {
        let entry_bar = source
            .observed_bar
            .checked_add(self.research_delay_bars)
            .and_then(|b| b.checked_add(self.wait_bars))
            .and_then(|b| b.checked_add(1))
            .ok_or("entry bar overflow")?;
        // A close exit completes the last held bar; an open exit is the
        // following boundary. Equal open/close timestamps retain phase order.
        let offset = match self.exit_phase {
            Phase::Open => self.hold_bars,
            Phase::Close => self.hold_bars.checked_sub(1).ok_or("zero holding period")?,
        };
        let exit_bar = entry_bar.checked_add(offset).ok_or("exit bar overflow")?;
        Ok(Schedule {
            source,
            entry_bar,
            exit_bar,
        })
    }

    fn validate_tick(self, t: Tick) -> Result<(), String> {
        if let Some(s) = t.signal {
            if t.phase != Phase::Close
                || s.observed_bar.checked_add(self.research_delay_bars) != Some(t.bar)
            {
                return Err("signal must arrive at its research-delay close".into());
            }
            if s.observed_ns > s.available_ns || s.available_ns > t.at_ns {
                return Err("signal observation or availability outside decision cutoff".into());
            }
        }
        Ok(())
    }
}

const SCHEMA: &str = "fixed-expiry.v1";

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Snapshot {
    schema: String,
    rule: Rule,
    last: Option<Tick>,
    last_seen: Option<u64>,
    active: Option<Schedule>,
    last_exit: Option<u64>,
}

#[derive(Clone)]
pub struct Scheduler(Snapshot);

impl Scheduler {
    pub fn new(rule: FixedExpiry) -> Result<Self, String> {
        rule.validate()?;
        Ok(Self(Snapshot {
            schema: SCHEMA.into(),
            rule,
            last: None,
            last_seen: None,
            active: None,
            last_exit: None,
        }))
    }

    pub fn rule(&self) -> Rule {
        self.0.rule
    }
    pub fn cursor(&self) -> Option<Tick> {
        self.0.last
    }

    pub fn position(&self) -> Position {
        let Some(active) = self.0.active else {
            return Position::Flat;
        };
        let signal_id = active.source.id;
        let exit_bar = active.exit_bar;
        if self.0.last.is_some_and(|t| t.bar >= active.entry_bar) {
            Position::Holding {
                signal_id,
                exit_bar,
            }
        } else {
            Position::Waiting {
                signal_id,
                entry_bar: active.entry_bar,
                exit_bar,
            }
        }
    }

    /// Supply open then close for every contiguous bar. For a shared boundary
    /// process the previous bar's close before the next bar's open. Exact
    /// retries of the latest tick are no-ops. Older or conflicting retries fail.
    pub fn step(&mut self, t: Tick) -> Result<Step, String> {
        let state = &mut self.0;
        if state.last == Some(t) {
            return Ok(Step {
                action: None,
                signal: Disposition::DuplicateTick,
            });
        }
        let ordered = match state.last {
            None => t.phase == Phase::Open,
            Some(prev) => match prev.phase {
                Phase::Open => t.phase == Phase::Close && t.bar == prev.bar && t.at_ns > prev.at_ns,
                Phase::Close => {
                    t.phase == Phase::Open
                        && prev.bar.checked_add(1) == Some(t.bar)
                        && t.at_ns >= prev.at_ns
                }
            },
        };
        if !ordered {
            return Err("noncontiguous or conflicting clock edge".into());
        }
        state.rule.validate_tick(t)?;
        // Resolve the entire edge before committing. Invalid evidence on an
        // expiry close must not consume the scheduled exit.
        let mut active = state.active;
        let mut last_exit = state.last_exit;
        let mut action = None;
        if let Some(plan) = active {
            if (t.bar, t.phase) == (plan.exit_bar, state.rule.exit_phase) {
                action = Some(Action::Exit(plan.source.id));
                active = None;
                last_exit = Some(t.bar);
            } else if t.bar == plan.entry_bar && t.phase == Phase::Open {
                action = Some(Action::Enter(plan.source.id));
            }
        }
        let signal = if let Some(event) = t.signal {
            if state.last_seen.is_some_and(|id| event.id <= id) {
                return Err("repeated or out-of-order signal".into());
            }
            // A delayed observation from before the exit still belongs to
            // the previous position. A fresh observation on the exit bar is valid.
            if active.is_some() || last_exit.is_some_and(|bar| event.observed_bar < bar) {
                Disposition::IgnoredBusy
            } else {
                active = Some(state.rule.schedule(event)?);
                Disposition::Scheduled
            }
        } else {
            Disposition::None
        };
        state.active = active;
        state.last_exit = last_exit;
        if let Some(event) = t.signal {
            state.last_seen = Some(event.id);
        }
        state.last = Some(t);
        Ok(Step { action, signal })
    }

    pub fn checkpoint(&self) -> Result<Vec<u8>, String> {
        serde_json::to_vec(&self.0).map_err(|e| e.to_string())
    }

    /// Verify the stored offsets and ordering. The caller separately pins
    /// the checkpoint digest, stream identity and configured rule.
    pub fn restore(bytes: &[u8]) -> Result<Self, String> {
        let state: Snapshot = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        if state.schema != SCHEMA || state.rule.hold_bars == 0 {
            return Err("invalid fixed-expiry checkpoint version or rule".into());
        }
        let Some(last) = state.last else {
            if state.active.is_some() || state.last_exit.is_some() || state.last_seen.is_some() {
                return Err("missing scheduler cursor".into());
            }
            return Ok(Self(state));
        };
        let rule = state.rule;
        rule.validate_tick(last)?;
        if last.signal.is_some_and(|s| Some(s.id) != state.last_seen)
            || state
                .last_exit
                .is_some_and(|b| (b, rule.exit_phase) > (last.bar, last.phase))
            || state.last_seen.is_some() != (state.active.is_some() || state.last_exit.is_some())
        {
            return Err("inconsistent event cursor".into());
        }
        if let Some(plan) = state.active {
            let src = plan.source;
            if rule.schedule(src)? != plan
                || (plan.exit_bar, rule.exit_phase) <= (last.bar, last.phase)
                || (src.observed_bar + rule.research_delay_bars, Phase::Close)
                    > (last.bar, last.phase)
                || (src.observed_bar + rule.research_delay_bars == last.bar
                    && last.signal != Some(src))
                || src.observed_ns > src.available_ns
                || src.available_ns > last.at_ns
                || state.last_seen.is_none_or(|id| id < src.id)
                || state.last_exit.is_some_and(|b| src.observed_bar < b)
            {
                return Err("invalid pending or held schedule".into());
            }
        }
        if last.signal.is_some_and(|event| {
            state.last_exit.is_none_or(|b| event.observed_bar >= b)
                && state
                    .active
                    .is_none_or(|p| p.source.id == event.id && p.source != event)
        }) {
            return Err("missing or conflicting scheduled event".into());
        }
        Ok(Self(state))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delayed() -> Rule {
        Rule {
            research_delay_bars: 1,
            wait_bars: 3,
            hold_bars: 20,
            exit_phase: Phase::Open,
        }
    }
    fn minute(hold_bars: u64) -> Rule {
        Rule {
            research_delay_bars: 0,
            wait_bars: 0,
            hold_bars,
            exit_phase: Phase::Close,
        }
    }
    fn tick(bar: u64, phase: Phase) -> Tick {
        Tick {
            bar,
            phase,
            at_ns: 10 * (bar as i64 + i64::from(phase == Phase::Close)),
            signal: None,
        }
    }
    fn event(bar: u64, delay: u64, id: u64) -> Tick {
        let mut t = tick(bar, Phase::Close);
        t.signal = Some(Signal {
            id,
            observed_bar: bar - delay,
            observed_ns: t.at_ns - 10 * delay as i64,
            available_ns: t.at_ns,
        });
        t
    }
    fn restart(s: &Scheduler) -> Scheduler {
        Scheduler::restore(&s.checkpoint().unwrap()).unwrap()
    }

    #[test]
    fn wait_then_hold_ignores_reentry_and_allows_exit_day_observation() {
        let mut s = Scheduler::new(delayed()).unwrap();
        let mut actions = Vec::new();
        for bar in 0..=30 {
            let out = s.step(tick(bar, Phase::Open)).unwrap();
            if let Some(action) = out.action {
                actions.push((bar, action));
            }
            if bar == 5 {
                assert!(matches!(
                    s.position(),
                    Position::Holding { exit_bar: 25, .. }
                ));
            }
            if bar == 25 {
                assert_eq!(s.position(), Position::Flat);
            }
            let close = match bar {
                1 | 3 | 5 | 20 | 25 | 26 => event(bar, 1, bar),
                _ => tick(bar, Phase::Close),
            };
            let out = s.step(close).unwrap();
            assert_eq!(out.action, None);
            match bar {
                1 | 26 => assert_eq!(out.signal, Disposition::Scheduled),
                3 | 5 | 20 | 25 => assert_eq!(out.signal, Disposition::IgnoredBusy),
                _ => assert_eq!(out.signal, Disposition::None),
            }
            if bar == 3 {
                assert!(matches!(
                    s.position(),
                    Position::Waiting { entry_bar: 5, .. }
                ));
            }
            s = restart(&s);
        }
        assert_eq!(
            actions,
            [
                (5, Action::Enter(1)),
                (25, Action::Exit(1)),
                (30, Action::Enter(26))
            ]
        );
    }

    #[test]
    fn close_exit_precedes_same_close_signal_and_next_open_can_share_timestamp() {
        let mut s = Scheduler::new(minute(3)).unwrap();
        for bar in 0..=3 {
            let a = s.step(tick(bar, Phase::Open)).unwrap().action;
            assert_eq!(
                a,
                if bar == 1 {
                    Some(Action::Enter(0))
                } else {
                    None
                }
            );
            let t = event(bar, 0, bar);
            let out = s.step(t).unwrap();
            if bar == 3 {
                assert_eq!(out.action, Some(Action::Exit(0)));
                assert_eq!(out.signal, Disposition::Scheduled);
            }
            s = restart(&s);
            assert_eq!(
                s.step(t).unwrap(),
                Step {
                    action: None,
                    signal: Disposition::DuplicateTick
                }
            );
        }
        let t = tick(4, Phase::Open);
        assert_eq!(s.step(t).unwrap().action, Some(Action::Enter(3)));
        s = restart(&s);
        assert_eq!(s.step(t).unwrap().action, None);
        assert!(matches!(
            s.position(),
            Position::Holding { exit_bar: 6, .. }
        ));
    }

    #[test]
    fn one_bar_trade_does_not_force_liquidation_at_prefix_end() {
        let mut s = Scheduler::new(minute(1)).unwrap();
        s.step(tick(0, Phase::Open)).unwrap();
        s.step(event(0, 0, 9)).unwrap();
        let mut tail = restart(&s);
        assert_eq!(
            tail.step(tick(1, Phase::Open)).unwrap().action,
            Some(Action::Enter(9))
        );
        let mut restored = restart(&tail);
        let close = tick(1, Phase::Close);
        assert_eq!(restored.step(close).unwrap().action, Some(Action::Exit(9)));
        assert_eq!(tail.step(close).unwrap().action, Some(Action::Exit(9)));
        assert_eq!(restored.position(), Position::Flat);
        assert_eq!(restored.checkpoint().unwrap(), tail.checkpoint().unwrap());
    }

    #[test]
    fn failures_do_not_consume_a_clock_edge_or_an_exit() {
        assert!(Scheduler::new(minute(0)).is_err());
        let mut s = Scheduler::new(minute(1)).unwrap();
        assert!(s.step(event(0, 0, 1)).is_err());
        s.step(tick(0, Phase::Open)).unwrap();
        let mut late = event(0, 0, 1);
        late.signal.as_mut().unwrap().available_ns += 1;
        let before = s.checkpoint().unwrap();
        assert!(s.step(late).is_err());
        assert_eq!(before, s.checkpoint().unwrap());
        s.step(event(0, 0, 1)).unwrap();
        assert!(s.step(tick(0, Phase::Close)).is_err());
        assert!(s.step(tick(2, Phase::Open)).is_err());
        let mut bad = tick(1, Phase::Open);
        bad.at_ns -= 1;
        assert!(s.step(bad).is_err());
        s.step(tick(1, Phase::Open)).unwrap();
        let held = s.checkpoint().unwrap();
        assert!(s.step(event(1, 0, 1)).is_err());
        assert!(s.step(event(1, 1, 2)).is_err());
        assert_eq!(held, s.checkpoint().unwrap());
        assert_eq!(
            s.step(tick(1, Phase::Close)).unwrap().action,
            Some(Action::Exit(1))
        );
    }

    #[test]
    fn invalid_checkpoint_and_schedule_overflow_fail_closed() {
        let mut s = Scheduler::new(delayed()).unwrap();
        s.step(tick(0, Phase::Open)).unwrap();
        s.step(tick(0, Phase::Close)).unwrap();
        s.step(tick(1, Phase::Open)).unwrap();
        s.step(event(1, 1, 2)).unwrap();
        let saved: serde_json::Value = serde_json::from_slice(&s.checkpoint().unwrap()).unwrap();
        for (path, value) in [
            ("/schema", serde_json::json!("unknown")),
            ("/rule/hold_bars", serde_json::json!(0)),
            ("/active/entry_bar", serde_json::json!(0)),
            ("/active/exit_bar", serde_json::json!(26)),
            ("/last_seen", serde_json::json!(1)),
        ] {
            let mut bad = saved.clone();
            *bad.pointer_mut(path).unwrap() = value;
            assert!(
                Scheduler::restore(&serde_json::to_vec(&bad).unwrap()).is_err(),
                "{path}"
            );
        }
        let mut overflow = Scheduler::new(minute(u64::MAX)).unwrap();
        overflow.step(tick(1, Phase::Open)).unwrap();
        assert!(overflow.step(event(1, 0, 1)).is_err());
    }

    #[test]
    fn minute_horizons_never_extend_and_completed_exits_do_not_repeat() {
        for hold in [5, 10, 15, 20, 30] {
            let mut s = Scheduler::new(minute(hold)).unwrap();
            for bar in 0..=hold {
                let open = tick(bar, Phase::Open);
                let action = s.step(open).unwrap().action;
                assert_eq!(action, (bar == 1).then_some(Action::Enter(0)));
                let close = if bar == hold {
                    tick(bar, Phase::Close)
                } else {
                    event(bar, 0, bar)
                };
                let action = s.step(close).unwrap().action;
                assert_eq!(action, (bar == hold).then_some(Action::Exit(0)));
                s = restart(&s);
                assert_eq!(s.cursor(), Some(close));
                assert_eq!(s.rule(), minute(hold));
                assert_eq!(s.step(close).unwrap().action, None);
            }
            assert_eq!(s.position(), Position::Flat);
            s.step(tick(hold + 1, Phase::Open)).unwrap();
            assert!(s.step(event(hold + 1, 0, 0)).is_err());
            assert_eq!(
                s.step(event(hold + 1, 0, hold + 1)).unwrap().signal,
                Disposition::Scheduled
            );
        }
    }
}
