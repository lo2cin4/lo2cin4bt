//! Same-row market factors. Bind names once against the actual column order.
use super::{field, nan_history, ComputedFieldError, NumericHistory, StoredField};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Inputs {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub numerator_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub denominator_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub left_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub right_symbol: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    #[serde(skip)]
    columns: Option<(usize, usize)>,
}

pub(crate) fn is_cross_asset(op: &str) -> bool {
    matches!(op, "cross_asset.ratio" | "cross_asset.spread")
}

pub(crate) fn validate(request: &crate::EngineRequestV2) -> Result<(), String> {
    use crate::runtime_route::{classify_runtime_route, RuntimeRoute};
    let plan = &request.strategy.decision_plan;
    let route = classify_runtime_route(request).map_err(|e| format!("{e:?}"))?;
    if !matches!(
        route,
        RuntimeRoute::DailyRank | RuntimeRoute::SingleAssetSignal
    ) && !(route == RuntimeRoute::CalendarOverlay
        && plan.rebalance.get("event_window").is_some())
    {
        return Err(
            "cross-asset fields require rank, position_state signals or an event window".into(),
        );
    }
    // Check the same transitive raw inputs for a native-only request as for
    // one with additional sealed as-of references, before any acquisition.
    crate::runtime_input_roles::validate_projection_roles(request)
}

impl Inputs {
    pub(crate) fn parse(value: &Value, symbols: &[String]) -> Result<Self, String> {
        let op = value["op"].as_str().unwrap_or_default();
        if !is_cross_asset(op) {
            return Ok(Self::default());
        }
        let keys = if op == "cross_asset.ratio" {
            ["numerator_symbol", "denominator_symbol"]
        } else {
            ["left_symbol", "right_symbol"]
        };
        for (key, v) in value.as_object().into_iter().flatten() {
            if !matches!(key.as_str(), "op" | "name" | "field") && !keys.contains(&key.as_str()) {
                return Err(format!("{op} does not accept {key}"));
            }
            if !v.is_string() {
                return Err(format!("{op} requires a string for {key}"));
            }
        }
        let mut inputs: Self = serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
        inputs.bind(op, symbols)?;
        Ok(inputs)
    }

    pub(crate) fn bind(&mut self, op: &str, symbols: &[String]) -> Result<(), String> {
        let (left, right) = match op {
            "cross_asset.ratio" => (&self.numerator_symbol, &self.denominator_symbol),
            "cross_asset.spread" => (&self.left_symbol, &self.right_symbol),
            _ => return Ok(()),
        };
        if !matches!(self.source(), "open" | "high" | "low" | "close" | "volume") {
            return Err(format!("{op} requires an OHLCV field"));
        }
        let index = |symbol: &Option<String>| {
            let name = symbol
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| format!("{op} requires both symbol names"))?;
            let mut matches = symbols
                .iter()
                .enumerate()
                .filter(|(_, s)| s.as_str() == name);
            match (matches.next(), matches.next()) {
                (Some((i, _)), None) => Ok(i),
                _ => Err(format!("{op} requires a unique universe symbol: {name}")),
            }
        };
        self.columns = Some((index(left)?, index(right)?));
        Ok(())
    }

    pub(super) fn source(&self) -> &str {
        self.field.as_deref().unwrap_or("close")
    }

    pub(super) fn columns(&self, width: usize) -> Result<(usize, usize), String> {
        self.columns
            .filter(|&(a, b)| a < width && b < width)
            .ok_or_else(|| "cross-asset symbols are not bound to the market columns".into())
    }
}

pub(super) fn compute(
    op: &str,
    inputs: &Inputs,
    fields: &BTreeMap<String, StoredField>,
    rows: usize,
    cols: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let (a, b) = inputs
        .columns(cols)
        .map_err(ComputedFieldError::InvalidParameter)?;
    let source = field(fields, inputs.source())?;
    let mut output = nan_history(rows, cols)?;
    if source.len() != output.len() {
        return Err(ComputedFieldError::InvalidParameter(
            "cross-asset input shape mismatch".into(),
        ));
    }
    for (row, target) in source.chunks_exact(cols).zip(output.chunks_exact_mut(cols)) {
        let (left, right) = (row[a], row[b]);
        if !left.is_finite() || !right.is_finite() {
            continue;
        }
        let value = match op {
            "cross_asset.ratio" if right <= 0.0 => continue,
            "cross_asset.ratio" => left / right,
            "cross_asset.spread" => left - right,
            _ => return Err(ComputedFieldError::UnsupportedOperation(op.into())),
        };
        if value.is_finite() {
            target.fill(value);
        }
    }
    Ok(output)
}
