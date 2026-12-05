//! Authority entry for sealed perpetual strategy decisions.
//! The public capability evidence pins this path and symbol.
use super::{EngineRequestV2, EngineRuntimeError};
use super::perpetual_sources::{evaluate_bar_decisions, PerpetualBarIntent};
use std::collections::BTreeMap;

pub(super) fn prepare_sparse_targets(
    request: &EngineRequestV2,
    close: &[f64],
    market: &BTreeMap<String, Vec<f64>>,
    dates: &crate::computed_fields::DateView<'_>,
    first: usize,
) -> Result<(Vec<PerpetualBarIntent>, Option<usize>), EngineRuntimeError> {
    evaluate_bar_decisions(request, close, market, dates, first)
}
