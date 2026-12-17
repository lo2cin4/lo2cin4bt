//! Single linkage on correlation distances followed by AFML recursive bisection.

use crate::statistics::correlation;
use serde::Serialize;

#[derive(Debug, Clone, Serialize)]
pub struct Merge {
    pub left: usize,
    pub right: usize,
    pub distance: f64,
}

#[derive(Debug, Clone, Serialize)]
pub struct Hrp {
    pub distances: Vec<Vec<f64>>,
    /// Leaves are input indices. Merge k creates node columns.len() + k.
    /// Distance ties prefer the lexicographically first original column pair.
    pub merges: Vec<Merge>,
    /// Depth-first traversal, smaller child node ID first.
    pub leaf_order: Vec<usize>,
    /// Long-only weights in the original column order.
    pub weights: Vec<f64>,
}

/// Supply synchronous factor observations for clustering, or synchronous
/// returns for allocation. All columns must share one dense, finite sample.
/// Constant columns and undefined cluster variances fail closed.
pub fn hrp(columns: &[&[f64]], min_samples: usize) -> Option<Hrp> {
    let samples = columns.first()?.len();
    if samples < min_samples.max(2) || columns.iter().any(|x| x.len() != samples) {
        return None;
    }
    let n = columns.len();
    let mut distances = vec![vec![0.; n]; n];
    let mut centered: Vec<Vec<f64>> = Vec::with_capacity(n);
    let mut variances = Vec::with_capacity(n);
    for (i, x) in columns.iter().enumerate() {
        // Remove the origin first to retain variation on large levels.
        let mean = x.iter().map(|v| v - x[0]).sum::<f64>() / samples as f64;
        let values: Vec<_> = x.iter().map(|v| v - x[0] - mean).collect();
        variances.push(variance(&values)?);
        for (j, y) in centered.iter().enumerate() {
            let rho = correlation(&values, y)?;
            let d = if 1. - rho < f64::EPSILON.sqrt() {
                // Near duplicates lose precision in 1 - rho. The same
                // distance is half the norm between the unit vectors.
                let a = variances[i].sqrt();
                let b = variances[j].sqrt();
                let ss = values
                    .iter()
                    .zip(y)
                    .map(|(x, y)| (x / a - y / b).powi(2))
                    .sum::<f64>();
                0.5 * (ss / (samples - 1) as f64).sqrt()
            } else {
                (0.5 * (1. - rho)).sqrt()
            };
            distances[i][j] = d;
            distances[j][i] = d;
        }
        centered.push(values);
    }
    let (merges, leaf_order) = single_linkage(&distances);
    let mut weights = vec![0.; n];
    bisect(&leaf_order, 1., &centered, &variances, &mut weights)?;
    Some(Hrp {
        distances,
        merges,
        leaf_order,
        weights,
    })
}

fn single_linkage(distances: &[Vec<f64>]) -> (Vec<Merge>, Vec<usize>) {
    // Kruskal's algorithm. At equal distance prefer the lexicographically
    // first pair of original column indices. Relabel only on successful joins.
    let n = distances.len();
    let mut edges = Vec::new();
    for (i, row) in distances.iter().enumerate() {
        for (j, &d) in row.iter().enumerate().skip(i + 1) {
            edges.push((d, i, j));
        }
    }
    edges.sort_unstable_by(|a, b| a.0.total_cmp(&b.0).then((a.1, a.2).cmp(&(b.1, b.2))));
    let mut labels: Vec<_> = (0..n).collect();
    let mut merges = Vec::with_capacity(n - 1);
    for (distance, i, j) in edges {
        let left = labels[i].min(labels[j]);
        let right = labels[i].max(labels[j]);
        if left == right {
            continue;
        }
        for id in &mut labels {
            if *id == left || *id == right {
                *id = n + merges.len();
            }
        }
        merges.push(Merge {
            left,
            right,
            distance,
        });
        if merges.len() == n - 1 {
            break;
        }
    }

    // A chain of ties can produce a tree of depth n - 1.
    let mut stack = vec![labels[0]];
    let mut order = Vec::with_capacity(n);
    while let Some(id) = stack.pop() {
        if id < n {
            order.push(id);
        } else {
            let node = &merges[id - n];
            stack.extend([node.right, node.left]);
        }
    }
    (merges, order)
}

fn variance(centered: &[f64]) -> Option<f64> {
    let v = centered.iter().map(|x| x * x).sum::<f64>() / (centered.len() - 1) as f64;
    (v.is_finite() && v > 0.).then_some(v)
}

// Compute w' Cov w directly from centered observations with inverse-variance
// weights. Scaling by the smallest variance keeps their ratios bounded.
fn cluster_variance(ids: &[usize], centered: &[Vec<f64>], variances: &[f64]) -> Option<f64> {
    if let &[id] = ids {
        return Some(variances[id]);
    }
    let scale = ids
        .iter()
        .map(|&i| variances[i])
        .fold(f64::INFINITY, f64::min);
    let mut mix = vec![0.; centered[0].len()];
    let mut total = 0.;
    for &i in ids {
        let weight = scale / variances[i];
        total += weight;
        for (v, x) in mix.iter_mut().zip(&centered[i]) {
            *v += weight * x;
        }
    }
    for v in &mut mix {
        *v /= total;
    }
    variance(&mix)
}

fn bisect(
    order: &[usize],
    mass: f64,
    centered: &[Vec<f64>],
    variances: &[f64],
    weights: &mut [f64],
) -> Option<()> {
    if !mass.is_finite() || mass <= 0. {
        return None;
    }
    if let &[id] = order {
        weights[id] = mass;
        return Some(());
    }
    let (left, right) = order.split_at(order.len() / 2);
    let a = cluster_variance(left, centered, variances)?;
    let b = cluster_variance(right, centered, variances)?;
    bisect(left, mass * (b / (a + b)), centered, variances, weights)?;
    bisect(right, mass * (a / (a + b)), centered, variances, weights)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tied_edges_and_odd_bisection_are_deterministic() {
        let x = [1., -1., 1., -1.];
        let y = [2., 2., -2., -2.];
        let z = [1., -1., -1., 1.];
        let result = hrp(&[&x, &y, &z], 4).unwrap();
        assert_eq!(result.leaf_order, [2, 0, 1]);
        // Uncorrelated columns reduce to normalized inverse variances.
        for (w, expected) in result.weights.iter().zip([4. / 9., 1. / 9., 4. / 9.]) {
            assert!((w - expected).abs() < 1e-14);
        }
    }

    #[test]
    fn hrp_requires_a_common_nondegenerate_sample() {
        let x = [1., 2., 3.];
        assert_eq!(hrp(&[&x], 3).unwrap().weights, [1.]);
        assert_eq!(hrp(&[&x, &x], 3).unwrap().distances[0][1], 0.);
        assert!(hrp(&[], 2).is_none());
        assert!(hrp(&[&x, &x[..2]], 2).is_none());
        assert!(hrp(&[&x], 4).is_none());
        assert!(hrp(&[&x, &[0.1; 3]], 3).is_none());
        assert!(hrp(&[&x, &[1., f64::NAN, 2.]], 2).is_none());
    }
}
