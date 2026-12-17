use super::Random;
use crate::computed_fields::returns::simple_return;

/// Inclusive bar offsets on the original clock. Concurrent panel observations
/// share t0. Never compress away intervening bars when filtering training data.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Span {
    pub t0: usize,
    pub t1: usize,
}

#[derive(Debug, Clone, Copy)]
pub struct BarrierLabel {
    pub span: Span,
    pub t1: i64,
    pub label: i8,
    pub realized_return: f64,
}

/// First close at either horizontal barrier (including the expiration bar).
/// Both distances are positive fractions. Omit the right-censored tail.
pub fn triple_barrier_labels(
    closes: &[(i64, f64)],
    profit_take: f64,
    stop_loss: f64,
    horizon: usize,
) -> Result<Vec<BarrierLabel>, String> {
    if horizon == 0
        || horizon >= closes.len()
        || [profit_take, stop_loss]
            .iter()
            .any(|v| !v.is_finite() || *v <= 0.)
        || closes.windows(2).any(|w| w[0].0 >= w[1].0)
        || closes.iter().any(|&(_, p)| !p.is_finite() || p <= 0.)
    {
        return Err("invalid price clock, barrier distance or expiration".into());
    }
    let mut out = Vec::with_capacity(closes.len() - horizon);
    for t0 in 0..closes.len() - horizon {
        let start = closes[t0].1;
        for (t, &(ts, price)) in closes
            .iter()
            .enumerate()
            .take(t0 + horizon + 1)
            .skip(t0 + 1)
        {
            let realized_return = simple_return(price, start);
            if !realized_return.is_finite() {
                return Err("non-finite barrier return".into());
            }
            let label = if price >= start + start * profit_take {
                1
            } else if price <= start - start * stop_loss {
                -1
            } else if t == t0 + horizon {
                0
            } else {
                continue;
            };
            out.push(BarrierLabel {
                span: Span { t0, t1: t },
                t1: ts,
                label,
                realized_return,
            });
            break;
        }
    }
    Ok(out)
}

#[derive(Debug)]
pub struct Uniqueness {
    /// One count per original bar, including uncovered bars.
    pub concurrency: Vec<usize>,
    pub average: Vec<f64>,
}

fn clock_len(spans: &[Span]) -> Result<usize, String> {
    if spans.iter().any(|s| s.t0 > s.t1) {
        return Err("reversed interval".into());
    }
    spans
        .iter()
        .map(|s| s.t1)
        .max()
        .and_then(|i| i.checked_add(1))
        .ok_or_else(|| "expected nonempty bar intervals".into())
}

pub fn sample_uniqueness(spans: &[Span]) -> Result<Uniqueness, String> {
    let n = clock_len(spans)?;
    let mut delta = vec![0isize; n];
    for s in spans {
        delta[s.t0] += 1;
        if s.t1 + 1 < n {
            delta[s.t1 + 1] -= 1;
        }
    }
    let mut active = 0;
    let concurrency: Vec<_> = delta
        .into_iter()
        .map(|change| {
            active += change;
            active as usize
        })
        .collect();
    let average = spans
        .iter()
        .map(|s| {
            concurrency[s.t0..=s.t1]
                .iter()
                .map(|&c| 1. / c as f64)
                .sum::<f64>()
                / (s.t1 - s.t0 + 1) as f64
        })
        .collect();
    Ok(Uniqueness {
        concurrency,
        average,
    })
}

/// Draw with replacement, recomputing each candidate's marginal uniqueness
/// against the intervals already drawn (including repeated draws).
pub fn sequential_bootstrap(spans: &[Span], draws: usize, seed: u64) -> Result<Vec<usize>, String> {
    let mut counts = vec![0usize; clock_len(spans)?];
    let mut rng = Random(seed);
    let mut selected = Vec::with_capacity(draws);
    let mut cumulative = Vec::with_capacity(spans.len());
    for _ in 0..draws {
        cumulative.clear();
        let mut total = 0.;
        for s in spans {
            total += counts[s.t0..=s.t1]
                .iter()
                .map(|&c| 1. / (1 + c) as f64)
                .sum::<f64>()
                / (s.t1 - s.t0 + 1) as f64;
            cumulative.push(total);
        }
        let cutoff = rng.unit() * total;
        let index = cumulative
            .partition_point(|&v| v <= cutoff)
            .min(spans.len() - 1);
        selected.push(index);
        let s = spans[index];
        for c in &mut counts[s.t0..=s.t1] {
            *c += 1;
        }
    }
    Ok(selected)
}
