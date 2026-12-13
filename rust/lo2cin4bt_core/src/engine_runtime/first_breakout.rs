//! Detect the rising edge of a strict breakout at a supplied decision cutoff.
//! The source layer owns bar alignment, release evidence and revision selection.

#[derive(Debug, Clone, Copy, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Observation {
    pub bar: u64,
    pub observed_ns: i64,
    pub available_ns: i64,
    pub value: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Breakout {
    pub previous_high: f64,
    pub above: bool,
    pub first: bool,
}

/// Stateless trigger over aligned and released history. No order timing or
/// portfolio sizing is implied by a crossing.
#[derive(Debug, Clone, Copy)]
pub struct FirstBreakout {
    lookback: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct BreakoutEvent {
    pub source: Observation,
    pub previous_high: f64,
}

impl FirstBreakout {
    pub fn new(lookback: usize) -> Result<Self, String> {
        if lookback == 0 || lookback.checked_add(2).is_none() {
            return Err("invalid breakout lookback".into());
        }
        Ok(Self { lookback })
    }

    pub fn event(
        self,
        prefix: &[Observation],
        decision_ns: i64,
    ) -> Result<Option<BreakoutEvent>, String> {
        let crossing = evaluate_prefix(prefix, self, decision_ns)?.filter(|hit| hit.first);
        Ok(crossing
            .zip(prefix.last())
            .map(|(hit, &source)| BreakoutEvent {
                source,
                previous_high: hit.previous_high,
            }))
    }
}

/// Evaluate the last sample in an aligned prefix. Both today's and yesterday's
/// tests exclude their own observation. None means incomplete warmup; invalid
/// inputs or values not yet available at the decision are errors.
pub fn evaluate(
    prefix: &[Observation],
    lookback: usize,
    decision_ns: i64,
) -> Result<Option<Breakout>, String> {
    evaluate_prefix(prefix, FirstBreakout::new(lookback)?, decision_ns)
}

fn evaluate_prefix(
    prefix: &[Observation],
    trigger: FirstBreakout,
    decision_ns: i64,
) -> Result<Option<Breakout>, String> {
    let lookback = trigger.lookback;
    let required = lookback + 2;
    let rows = &prefix[prefix.len().saturating_sub(required)..];
    for (i, row) in rows.iter().enumerate() {
        if !row.value.is_some_and(f64::is_finite) {
            return Err(format!(
                "missing or nonfinite breakout input at bar {}",
                row.bar
            ));
        }
        if row.observed_ns > row.available_ns || row.available_ns > decision_ns {
            return Err(format!(
                "invalid or unavailable breakout clock at bar {}",
                row.bar
            ));
        }
        if i > 0
            && (rows[i - 1].bar.checked_add(1) != Some(row.bar)
                || rows[i - 1].observed_ns >= row.observed_ns)
        {
            return Err(format!("noncontiguous breakout series at bar {}", row.bar));
        }
    }
    if rows.len() < required {
        return Ok(None);
    }
    let value = |r: &Observation| r.value.expect("validated breakout input");
    let high = |start: usize| {
        rows[start..start + lookback]
            .iter()
            .map(value)
            .fold(f64::NEG_INFINITY, f64::max)
    };
    let previous_high = high(1);
    let above = value(&rows[lookback + 1]) > previous_high;
    let first = above && value(&rows[lookback]) <= high(0);
    Ok(Some(Breakout {
        previous_high,
        above,
        first,
    }))
}

/// Inclusive simple-return decline over an exact number of uniform bars.
/// A threshold of 0.03 means a three percent loss. The position scheduler
/// decides whether another qualifying bar may open a new position.
pub fn lagged_drop(
    prefix: &[Observation],
    lag: usize,
    interval_ns: i64,
    threshold: f64,
    decision_ns: i64,
) -> Result<Option<bool>, String> {
    let n = lag
        .checked_add(1)
        .filter(|_| lag > 0)
        .ok_or("invalid drop lag")?;
    if interval_ns <= 0
        || !threshold.is_finite()
        || threshold <= 8. * f64::EPSILON
        || threshold >= 1.
    {
        return Err("invalid bar interval or decline threshold".into());
    }
    let rows = &prefix[prefix.len().saturating_sub(n)..];
    for (i, o) in rows.iter().enumerate() {
        if !o.value.is_some_and(|x| x.is_finite() && x > 0.)
            || o.observed_ns > o.available_ns
            || o.available_ns > decision_ns
        {
            return Err(format!("invalid or unavailable drop input at {}", o.bar));
        }
        if i > 0
            && (rows[i - 1].bar.checked_add(1) != Some(o.bar)
                || rows[i - 1].observed_ns.checked_add(interval_ns) != Some(o.observed_ns))
        {
            return Err(format!("missing fixed interval at {}", o.bar));
        }
    }
    if rows.len() < n {
        return Ok(None);
    }
    let ratio = rows[lag].value.unwrap() / rows[0].value.unwrap();
    if !ratio.is_finite() || ratio <= 0. {
        return Err("unrepresentable price ratio".into());
    }
    Ok(Some(ratio - 1. <= -threshold + 8. * f64::EPSILON))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn fixed_interval_drawdown_includes_the_threshold_without_edge_filtering() {
        let mut obs = samples(&[100., 97., 94.09]);
        assert_eq!(lagged_drop(&obs[..1], 1, 1, 0.03, 0).unwrap(), None);
        assert_eq!(lagged_drop(&obs[..2], 1, 1, 0.03, 1).unwrap(), Some(true));
        assert_eq!(lagged_drop(&obs, 1, 1, 0.03, 2).unwrap(), Some(true));
        assert_eq!(lagged_drop(&obs, 2, 1, 0.06, 2).unwrap(), Some(false));
        obs[2].available_ns = 3;
        assert!(lagged_drop(&obs, 2, 1, 0.03, 2).is_err());
        obs[2].observed_ns = 3;
        assert!(lagged_drop(&obs, 2, 1, 0.03, 3).is_err());
    }
    #[test]
    fn fixed_interval_drawdown_refuses_invalid_prices_and_windows() {
        let obs = samples(&[100., 0., 97.]);
        assert!(lagged_drop(&obs, 2, 1, 0.03, 2).is_err());
        assert!(lagged_drop(&obs, 0, 1, 0.03, 2).is_err());
        assert!(lagged_drop(&obs, 2, 0, 0.03, 2).is_err());
        assert!(lagged_drop(&obs, usize::MAX, 1, 0.03, 2).is_err());
        assert!(lagged_drop(&obs, 2, 1, f64::NAN, 2).is_err());
    }
    fn samples(values: &[f64]) -> Vec<Observation> {
        values
            .iter()
            .enumerate()
            .map(|(i, &value)| Observation {
                bar: i as u64,
                observed_ns: i as i64,
                available_ns: i as i64,
                value: Some(value),
            })
            .collect()
    }
    #[test]
    fn trigger_returns_only_first_available_crossing_with_source_evidence() {
        let trigger = FirstBreakout::new(2).unwrap();
        let mut rows = samples(&[2., 1., 1., 3., 4.]);
        assert!(trigger.event(&rows[..3], 2).unwrap().is_none());
        rows[3].available_ns = 4;
        assert!(trigger.event(&rows[..4], 3).is_err());
        let first = trigger.event(&rows[..4], 4).unwrap().unwrap();
        assert_eq!(first.source.bar, 3);
        assert_eq!(first.source.available_ns, 4);
        assert_eq!(first.previous_high, 1.);
        assert!(trigger.event(&rows, 4).unwrap().is_none());
    }

    #[test]
    fn prior_window_is_exclusive_strict_and_edge_triggered() {
        let data = samples(&[3., 2., 1., 3., 3., 4., 5., 4., 6.]);
        let hit = |n| evaluate(&data[..n], 3, n as i64 - 1).unwrap();
        assert_eq!(hit(4), None);
        assert!(!hit(5).unwrap().first);
        let edge = hit(6).unwrap();
        assert_eq!(edge.previous_high, 3.);
        assert!(edge.first);
        assert!(hit(7).unwrap().above);
        assert!(!hit(7).unwrap().first);
        assert!(!hit(8).unwrap().first);
        assert!(hit(9).unwrap().first);
    }

    #[test]
    fn unavailable_history_or_invalid_clocks_are_not_negative_signals() {
        let mut data = samples(&[2., 1., 1., 3.]);
        data[0].available_ns = 4;
        assert!(evaluate(&data, 2, 3).is_err());
        assert!(evaluate(&data, 2, 4).unwrap().unwrap().first);
        data[0].available_ns = 0;
        assert!(evaluate(&data, 2, 2).is_err());
        data[3].available_ns = 2;
        assert!(evaluate(&data, 2, 3).is_err());
        data[3].available_ns = 3;
        data[3].bar = 4;
        assert!(evaluate(&data, 2, 3).is_err());
        data[3].bar = 3;
        data[3].observed_ns = 2;
        assert!(evaluate(&data, 2, 3).is_err());
    }

    #[test]
    fn invalid_lookback_or_missing_value_fails_closed() {
        let mut data = samples(&[2., 1., 1., 3.]);
        assert!(evaluate(&data, 0, 3).is_err());
        assert!(evaluate(&data, usize::MAX, 3).is_err());
        for value in [
            None,
            Some(f64::NAN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
        ] {
            data[2].value = value;
            assert!(evaluate(&data, 2, 3).is_err());
            assert!(evaluate(&data[..3], 2, 3).is_err());
        }
    }
}
