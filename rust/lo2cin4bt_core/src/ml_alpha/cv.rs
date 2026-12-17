use super::Span;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Split {
    pub train: Vec<usize>,
    pub test: Vec<usize>,
}

#[derive(Debug)]
pub struct Cpcv {
    pub splits: Vec<Split>,
    /// paths[p][sample] indexes the split supplying that OOS prediction.
    pub paths: Vec<Vec<usize>>,
}

impl Cpcv {
    /// Predictions are in split order and within each split in test order.
    pub fn reconstruct(&self, predictions: &[Vec<f64>]) -> Result<Vec<Vec<f64>>, String> {
        if predictions.len() != self.splits.len()
            || self
                .splits
                .iter()
                .zip(predictions)
                .any(|(s, p)| s.test.len() != p.len() || p.iter().any(|v| !v.is_finite()))
        {
            return Err("expected one finite prediction per split/test observation".into());
        }
        self.paths
            .iter()
            .map(|path| {
                path.iter()
                    .enumerate()
                    .map(|(i, &id)| {
                        let split = self.splits.get(id).ok_or("missing path split")?;
                        let pos = split
                            .test
                            .binary_search(&i)
                            .map_err(|_| "path refers to a training sample")?;
                        Ok(predictions[id][pos])
                    })
                    .collect()
            })
            .collect()
    }
}

/// Lexicographic k-subsets, shared with combinatorially symmetric CV.
pub(super) fn combinations(n: usize, k: usize) -> impl Iterator<Item = Vec<usize>> {
    let mut next = (0..k).collect::<Vec<_>>();
    std::iter::from_fn(move || {
        if next.is_empty() {
            return None;
        }
        let result = next.clone();
        if let Some(i) = (0..k).rev().find(|&i| next[i] < n - k + i) {
            next[i] += 1;
            for j in i + 1..k {
                next[j] = next[j - 1] + 1;
            }
        } else {
            next.clear();
        }
        Some(result)
    })
}

fn boundaries(spans: &[Span], n: usize) -> Result<Vec<usize>, String> {
    if n < 2 || spans.iter().any(|s| s.t0 > s.t1) || spans.windows(2).any(|w| w[0].t0 > w[1].t0) {
        return Err(
            "expected ordered label starts, valid intervals and at least two groups".into(),
        );
    }
    let starts: Vec<_> = (0..spans.len())
        .filter(|&i| i == 0 || spans[i - 1].t0 != spans[i].t0)
        .collect();
    if n > starts.len() {
        return Err("more groups than distinct origins".into());
    }
    let mut bounds: Vec<_> = (0..n)
        .map(|i| starts[i * (starts.len() / n) + i.min(starts.len() % n)])
        .collect();
    bounds.push(spans.len());
    Ok(bounds)
}

fn purge(
    spans: &[Span],
    bounds: &[usize],
    groups: &[usize],
    embargo: usize,
) -> Result<Split, String> {
    let mut test = Vec::new();
    // Union of closed test spans, extending the right edge by actual bars.
    // Never bridge the gap between two nonadjacent CPCV groups.
    let mut forbidden: Vec<Span> = Vec::new();
    for &group in groups {
        let start = bounds[group];
        let end = bounds[group + 1];
        test.extend(start..end);
        for &Span { t0, t1 } in &spans[start..end] {
            let end = t1.saturating_add(embargo);
            if let Some(last) = forbidden.last_mut().filter(|s| s.t1 >= t0) {
                last.t1 = last.t1.max(end);
            } else {
                forbidden.push(Span { t0, t1: end });
            }
        }
    }
    let mut train = Vec::new();
    let mut first = 0;
    for (i, s) in spans.iter().enumerate() {
        while first < forbidden.len() && forbidden[first].t1 < s.t0 {
            first += 1;
        }
        if first == forbidden.len() || s.t1 < forbidden[first].t0 {
            train.push(i);
        }
    }
    if train.is_empty() {
        return Err("no observations survive purging and embargo".into());
    }
    Ok(Split { train, test })
}

pub fn purged_kfold_splits(
    spans: &[Span],
    n: usize,
    embargo_bars: usize,
) -> Result<Vec<Split>, String> {
    let bounds = boundaries(spans, n)?;
    (0..n)
        .map(|g| purge(spans, &bounds, &[g], embargo_bars))
        .collect()
}

/// Every group occurs in C(n-1,k-1) tests. Its j-th occurrence supplies
/// exactly that group's contiguous segment of path j, once and only once.
pub fn cpcv_splits(
    spans: &[Span],
    n: usize,
    k: usize,
    embargo_bars: usize,
) -> Result<Cpcv, String> {
    let bounds = boundaries(spans, n)?;
    if k == 0 || k >= n {
        return Err("expected 0 < k < n".into());
    }
    let mut splits = Vec::new();
    let mut paths: Vec<Vec<usize>> = Vec::new();
    let mut occurrences = vec![0; n];
    for groups in combinations(n, k) {
        let split = purge(spans, &bounds, &groups, embargo_bars)?;
        for g in groups {
            let p = occurrences[g];
            if p == paths.len() {
                paths.push(vec![usize::MAX; spans.len()]);
            }
            paths[p][bounds[g]..bounds[g + 1]].fill(splits.len());
            occurrences[g] += 1;
        }
        splits.push(split);
    }
    Ok(Cpcv { splits, paths })
}
