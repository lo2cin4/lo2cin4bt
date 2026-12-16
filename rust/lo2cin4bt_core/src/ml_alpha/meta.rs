use super::{sample_uniqueness, Model, ModelSpec, Span};
use serde::Serialize;

/// `trained_through` is the last bar of any label used to fit the primary
/// strategy. It must precede this example's decision even for a short trade.
pub struct MetaSample<'a> {
    pub features: &'a [f64],
    pub span: Span,
    pub trained_through: usize,
    pub side: i8,
    pub realized_return: f64,
}

#[derive(Debug, Serialize)]
pub struct MetaModel {
    classifier: Model,
    first_prediction: usize,
}

fn with_side(x: &[f64], side: i8) -> Result<Vec<f64>, String> {
    if !matches!(side, -1 | 1) {
        return Err("expected an OOF side of -1 or +1".into());
    }
    let mut row = x.to_vec();
    row.push(side as f64);
    Ok(row)
}

/// Reject in-sample directions, unresolved outcomes and embargo violations.
/// Use only this secondary fold's spans to compute uniqueness.
pub fn fit_meta(
    spec: &ModelSpec,
    training: &[MetaSample<'_>],
    first_prediction: usize,
    embargo_bars: usize,
) -> Result<MetaModel, String> {
    if !spec.is_classifier() {
        return Err("meta-labeling requires a classifier".into());
    }
    let mut x = Vec::new();
    let mut y = Vec::new();
    let mut spans = Vec::new();
    for row in training {
        if row.trained_through.saturating_add(embargo_bars) >= row.span.t0
            || row.span.t1.saturating_add(embargo_bars) >= first_prediction
            || !row.realized_return.is_finite()
        {
            return Err("in-fold direction or unresolved meta-label".into());
        }
        x.push(with_side(row.features, row.side)?);
        y.push(f64::from(row.realized_return * row.side as f64 > 0.));
        spans.push(row.span);
    }
    let weights = sample_uniqueness(&spans)?.average;
    Ok(MetaModel {
        classifier: Model::fit(spec, &x, &y, Some(&weights))?,
        first_prediction,
    })
}

impl MetaModel {
    pub fn predict(&self, features: &[f64], side: i8, origin: usize) -> Result<f64, String> {
        if origin < self.first_prediction {
            return Err("in-fold meta prediction".into());
        }
        self.classifier.predict(&with_side(features, side)?)
    }
}

/// Optional steps per unit of exposure, e.g. 10 gives increments of 0.1.
pub fn bet_size(side: i8, p: f64, steps: Option<u32>) -> Result<f64, String> {
    if !matches!(side, -1 | 1) || !(0.0..=1.).contains(&p) || steps == Some(0) {
        return Err("invalid side, probability or sizing grid".into());
    }
    let size = side as f64 * (2. * p - 1.);
    Ok(steps
        .map_or(size, |n| (size * n as f64).round() / n as f64)
        .clamp(-1., 1.))
}
