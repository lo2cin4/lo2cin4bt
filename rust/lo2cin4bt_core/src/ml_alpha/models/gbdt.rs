//! Exact greedy splits on weighted second-order loss reduction.
use super::{sigmoid, GbdtConfig, Objective, Training};
use crate::ml_alpha::shuffle;
use serde::Serialize;

#[derive(Debug, Serialize)]
enum Tree {
    Leaf(f64),
    Branch {
        feature: usize,
        threshold: f64,
        left: Box<Tree>,
        right: Box<Tree>,
    },
}

impl Tree {
    fn predict(&self, row: &[f64]) -> f64 {
        match self {
            Self::Leaf(v) => *v,
            Self::Branch {
                feature,
                threshold,
                left,
                right,
            } => if row[*feature] <= *threshold {
                left
            } else {
                right
            }
            .predict(row),
        }
    }
}

#[derive(Debug, Serialize)]
pub(super) struct Ensemble {
    initial: f64,
    trees: Vec<Tree>,
    pub(super) mdi: Vec<f64>,
}

impl Ensemble {
    pub(super) fn predict(&self, row: &[f64]) -> f64 {
        self.trees
            .iter()
            .fold(self.initial, |p, tree| p + tree.predict(row))
    }
}

#[derive(Clone, Copy, Default)]
struct Stats {
    residual: f64,
    curvature: f64,
}

impl Stats {
    fn add(&mut self, other: Self) {
        self.residual += other.residual;
        self.curvature += other.curvature;
    }

    fn score(self, l2: f64) -> f64 {
        0.5 * self.residual.powi(2) / (self.curvature + l2)
    }
}

struct Builder<'a> {
    config: &'a GbdtConfig,
    x: &'a [&'a [f64]],
    stats: &'a [Stats],
    mdi: &'a mut [f64],
}

impl Builder<'_> {
    fn grow(&mut self, rows: &mut [usize], depth: usize) -> Result<Tree, String> {
        let c = self.config;
        let mut total = Stats::default();
        for &r in rows.iter() {
            total.add(self.stats[r]);
        }
        let parent = total.score(c.l2_reg);
        let weight = c.learning_rate * total.residual / (total.curvature + c.l2_reg);
        if !parent.is_finite() || !weight.is_finite() {
            return Err("nonfinite tree loss or weight".into());
        }
        if depth == c.max_depth || rows.len() / 2 < c.min_samples_leaf {
            return Ok(Tree::Leaf(weight));
        }

        let mut feature = 0;
        let mut threshold = 0.;
        let mut gain = 0.;
        let mut suffix = vec![Stats::default(); rows.len()];
        for j in 0..self.mdi.len() {
            let column = |i: usize| self.x[i][j];
            // Original row index breaks ties so accumulation is reproducible.
            rows.sort_unstable_by(|&a, &b| column(a).total_cmp(&column(b)).then(a.cmp(&b)));
            let mut right = Stats::default();
            for (s, &row) in suffix.iter_mut().zip(rows.iter()).rev() {
                right.add(self.stats[row]);
                *s = right;
            }
            let mut left = Stats::default();
            for i in 1..=rows.len() - c.min_samples_leaf {
                left.add(self.stats[rows[i - 1]]);
                let (lo, hi) = (column(rows[i - 1]), column(rows[i]));
                if i < c.min_samples_leaf || lo == hi {
                    continue;
                }
                let improvement = left.score(c.l2_reg) + suffix[i].score(c.l2_reg) - parent;
                if !improvement.is_finite() {
                    return Err("nonfinite tree split gain".into());
                }
                if improvement > gain {
                    gain = improvement;
                    feature = j;
                    let midpoint = lo.midpoint(hi);
                    threshold = if midpoint < hi { midpoint } else { lo };
                }
            }
        }
        if gain <= f64::EPSILON * parent {
            return Ok(Tree::Leaf(weight));
        }
        self.mdi[feature] += gain;
        let is_right = |r: &usize| self.x[*r][feature] > threshold;
        rows.sort_by_key(is_right);
        let middle = rows.partition_point(|r| !is_right(r));
        let (left, right) = rows.split_at_mut(middle);
        Ok(Tree::Branch {
            feature,
            threshold,
            left: Box::new(self.grow(left, depth + 1)?),
            right: Box::new(self.grow(right, depth + 1)?),
        })
    }
}

pub(super) fn fit(c: &GbdtConfig, train: &Training<'_>, initial: f64) -> Result<Ensemble, String> {
    let valid_rate = |v: f64| v > 0. && v <= 1.;
    if c.n_estimators == 0
        || !(1..=32).contains(&c.max_depth)
        || !valid_rate(c.learning_rate)
        || c.min_samples_leaf == 0
        || !c.l2_reg.is_finite()
        || c.l2_reg < 0.
        || !valid_rate(c.subsample)
    {
        return Err("invalid GBDT size, depth (1..=32), rate, penalty or subsample".into());
    }
    let mut model = Ensemble {
        initial,
        trees: vec![],
        mdi: vec![0.; train.x[0].len()],
    };
    if train.y.iter().all(|&v| v == train.y[0]) {
        return Ok(model);
    }
    let n = train.x.len();
    let sample_size = (c.subsample * n as f64).ceil() as usize;
    let mut margins = vec![initial; n];
    for round in 0..c.n_estimators {
        let mut rows: Vec<_> = (0..n).collect();
        if sample_size < n {
            shuffle(&mut rows, c.seed.wrapping_add(round as u64));
            rows.truncate(sample_size);
        }
        let stats: Vec<_> = margins
            .iter()
            .enumerate()
            .map(|(i, &margin)| {
                let (p, curvature) = match c.objective {
                    Objective::Regression => (margin, 1.),
                    Objective::Binary => {
                        let p = sigmoid(margin);
                        (p, (p * (1. - p)).max(1e-12))
                    }
                };
                Stats {
                    residual: train.w[i] * (train.y[i] - p),
                    curvature: train.w[i] * curvature,
                }
            })
            .collect();
        let tree = Builder {
            config: c,
            x: &train.x,
            stats: &stats,
            mdi: &mut model.mdi,
        }
        .grow(&mut rows, 0)?;
        for (x, margin) in train.x.iter().zip(&mut margins) {
            *margin += tree.predict(x);
            if !margin.is_finite() {
                return Err("tree margin overflow".into());
            }
        }
        model.trees.push(tree);
    }
    let total = model.mdi.iter().sum::<f64>();
    if !total.is_finite() {
        return Err("tree gain overflow".into());
    }
    if total > 0. {
        for gain in &mut model.mdi {
            *gain /= total;
        }
    }
    Ok(model)
}
