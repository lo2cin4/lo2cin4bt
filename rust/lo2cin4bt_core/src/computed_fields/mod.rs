pub(crate) mod availability;
mod history_storage;
pub(crate) use history_storage::{NumericHistory, RowHistory, StoredField};
pub(crate) mod cross_asset;
mod cross_section;
pub(crate) mod dependency_plan;
pub(crate) mod indicators;
mod math;
pub mod research_sma;
pub mod returns;
mod transforms;

use crate::exchange_calendar::ExchangeCalendar;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ComputedFieldEvaluationDomain {
    ReferenceStream { feature_id: String },
}

impl ComputedFieldEvaluationDomain {
    pub fn feature_id(&self) -> &str {
        match self {
            Self::ReferenceStream { feature_id } => feature_id,
        }
    }
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ComputedFieldSpec {
    pub name: String,
    pub op: String,
    #[serde(flatten)]
    pub cross_asset: cross_asset::Inputs,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default)]
    pub right_source: Option<String>,
    #[serde(default)]
    pub value: Option<f64>,
    #[serde(default)]
    pub period: Option<usize>,
    #[serde(default)]
    pub fastperiod: Option<usize>,
    #[serde(default)]
    pub slowperiod: Option<usize>,
    #[serde(default)]
    pub signalperiod: Option<usize>,
    #[serde(default)]
    pub stddev: Option<f64>,
    #[serde(default)]
    pub percentile: Option<f64>,
    #[serde(default)]
    pub annualize: Option<bool>,
    #[serde(default)]
    pub output: Option<String>,
    #[serde(default)]
    pub band: Option<String>,
    #[serde(default)]
    pub high_source: Option<String>,
    #[serde(default)]
    pub low_source: Option<String>,
    #[serde(default)]
    pub close_source: Option<String>,
    #[serde(default)]
    pub method: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub smoothing: Option<String>,
    #[serde(default)]
    pub sampling: Option<String>,
    #[serde(default)]
    pub start_lag: Option<usize>,
    #[serde(default)]
    pub end_lag: Option<usize>,
    #[serde(default)]
    pub lower: Option<f64>,
    #[serde(default)]
    pub upper: Option<f64>,
    #[serde(default)]
    pub ascending: Option<bool>,
    #[serde(default)]
    pub condition: Option<String>,
    #[serde(default)]
    pub true_source: Option<String>,
    #[serde(default)]
    pub true_value: Option<f64>,
    #[serde(default)]
    pub false_source: Option<String>,
    #[serde(default)]
    pub false_value: Option<f64>,
    #[serde(default)]
    pub evaluation_domain: Option<ComputedFieldEvaluationDomain>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub formula_parameters: BTreeMap<String, f64>,
}

impl ComputedFieldSpec {
    fn formula_inputs(&self) -> Result<BTreeSet<&'static str>, ComputedFieldError> {
        let expression = self.expression.as_deref().ok_or_else(|| {
            ComputedFieldError::InvalidParameter("formula expression is required".into())
        })?;
        crate::formula_indicator::validate(expression, |name| {
            self.formula_parameters.get(name).copied().filter(|v| v.is_finite())
                .map(|v| vec![v]).ok_or_else(|| format!("missing formula parameter: {name}"))
        }).map_err(ComputedFieldError::InvalidParameter)
    }

    pub(crate) fn required_period(&self) -> Result<usize, ComputedFieldError> {
        self.period.filter(|period| *period > 0).ok_or_else(|| {
            ComputedFieldError::InvalidParameter(format!("{} requires a positive period", self.op))
        })
    }
}

pub(crate) fn materialize_computed_field_specs(
    values: &[Value],
    parameters: &BTreeMap<String, Value>,
    symbols: &[String],
) -> Result<Vec<ComputedFieldSpec>, ComputedFieldError> {
    values
        .iter()
        .map(|value| {
            let name = string_field(value, "name")?.ok_or_else(|| {
                ComputedFieldError::InvalidParameter("computed field name is required".to_string())
            })?;
            let op = string_field(value, "op")?.ok_or_else(|| {
                ComputedFieldError::InvalidParameter("computed field op is required".to_string())
            })?;
            let smoothing = string_field(value, "smoothing")?;
            if smoothing.as_ref().is_some_and(|s| op != "indicator.rsi" || !matches!(s.as_str(), "simple" | "wilder")) {
                return Err(ComputedFieldError::InvalidParameter("indicator.rsi smoothing requires simple or wilder".into()));
            }
            let evaluation_domain = value
                .get("evaluation_domain")
                .map(|domain| {
                    serde_json::from_value::<ComputedFieldEvaluationDomain>(domain.clone())
                        .map_err(|error| {
                            ComputedFieldError::InvalidParameter(format!(
                                "computed field evaluation_domain is invalid: {error}"
                            ))
                        })
                        .and_then(|domain| {
                            if domain.feature_id().trim().is_empty() {
                                Err(ComputedFieldError::InvalidParameter(
                                    "computed field evaluation_domain.feature_id is required"
                                        .to_string(),
                                ))
                            } else {
                                Ok(domain)
                            }
                        })
                })
                .transpose()?;
            let (period, sampling) = if op == "return.period_to_date" {
                (None, string_field(value, "period")?)
            } else {
                (resolved_usize_field(value, "period", parameters, true)?, string_field(value, "sampling")?)
            };
            let mut spec = ComputedFieldSpec {
                name,
                op,
                cross_asset: cross_asset::Inputs::parse(value, symbols)
                    .map_err(ComputedFieldError::InvalidParameter)?,
                source: string_field(value, "source")?,
                right_source: string_field(value, "right_source")?,
                value: resolved_f64_field(value, "value", parameters)?,
                period,
                fastperiod: resolved_usize_field(value, "fastperiod", parameters, true)?,
                slowperiod: resolved_usize_field(value, "slowperiod", parameters, true)?,
                signalperiod: resolved_usize_field(value, "signalperiod", parameters, true)?,
                stddev: resolved_f64_field(value, "stddev", parameters)?,
                percentile: resolved_f64_field(value, "percentile", parameters)?,
                annualize: bool_field(value, "annualize")?,
                output: string_field(value, "output")?,
                band: string_field(value, "band")?,
                high_source: string_field(value, "high_source")?.or(string_field(value, "high")?),
                low_source: string_field(value, "low_source")?.or(string_field(value, "low")?),
                close_source: string_field(value, "close_source")?,
                method: string_field(value, "method")?.or(string_field(value, "average")?),
                smoothing,
                sampling,
                start_lag: resolved_usize_field(value, "start_lag", parameters, true)?,
                end_lag: resolved_usize_field(value, "end_lag", parameters, false)?,
                lower: resolved_f64_field(value, "lower", parameters)?,
                upper: resolved_f64_field(value, "upper", parameters)?,
                ascending: bool_field(value, "ascending")?,
                condition: string_field(value, "condition")?,
                true_source: string_field(value, "true_source")?,
                true_value: resolved_f64_field(value, "true_value", parameters)?,
                false_source: string_field(value, "false_source")?,
                false_value: resolved_f64_field(value, "false_value", parameters)?,
                evaluation_domain,
                expression: None,
                formula_parameters: BTreeMap::new(),
            };
            if spec.op == "indicator.formula" {
                let expression = string_field(value, "expression")?.ok_or_else(|| {
                    ComputedFieldError::InvalidParameter("formula expression is required".into())
                })?;
                crate::formula_indicator::validate(&expression, |name| {
                    let param = parameters.get(name).unwrap_or(&value["params"][name]);
                    crate::formula_indicator::parameter(param, name).map(|v| vec![v])
                }).map_err(ComputedFieldError::InvalidParameter)?;
                let defaults = value["params"].as_object().into_iter().flatten();
                for (name, number) in defaults.chain(parameters) {
                    if let Some(number) = number.as_f64() {
                        spec.formula_parameters.insert(name.clone(), number);
                    }
                }
                spec.expression = Some(expression);
            }
            Ok(spec)
        })
        .collect()
}

fn resolved_field<'a>(
    value: &'a Value,
    field: &str,
    parameters: &'a BTreeMap<String, Value>,
) -> Result<Option<&'a Value>, ComputedFieldError> {
    let Some(raw) = value.get(field) else {
        return Ok(None);
    };
    let Some(reference) = raw.get("param_ref").and_then(Value::as_str) else {
        return Ok(Some(raw));
    };
    parameters.get(reference).map(Some).ok_or_else(|| {
        ComputedFieldError::InvalidParameter(format!(
            "computed field parameter {reference} is unresolved"
        ))
    })
}

fn resolved_usize_field(
    value: &Value,
    field: &str,
    parameters: &BTreeMap<String, Value>,
    positive: bool,
) -> Result<Option<usize>, ComputedFieldError> {
    resolved_field(value, field, parameters)?
        .map(|raw| {
            raw.as_u64()
                .filter(|number| !positive || *number > 0)
                .map(|number| number as usize)
                .ok_or_else(|| {
                    ComputedFieldError::InvalidParameter(format!(
                        "computed field {field} must be {} integer",
                        if positive {
                            "a positive"
                        } else {
                            "a non-negative"
                        }
                    ))
                })
        })
        .transpose()
}

fn resolved_f64_field(
    value: &Value,
    field: &str,
    parameters: &BTreeMap<String, Value>,
) -> Result<Option<f64>, ComputedFieldError> {
    resolved_field(value, field, parameters)?
        .map(|raw| {
            raw.as_f64().ok_or_else(|| {
                ComputedFieldError::InvalidParameter(format!(
                    "computed field {field} must be numeric"
                ))
            })
        })
        .transpose()
}

fn string_field(value: &Value, field: &str) -> Result<Option<String>, ComputedFieldError> {
    value
        .get(field)
        .map(|raw| {
            raw.as_str().map(str::to_string).ok_or_else(|| {
                ComputedFieldError::InvalidParameter(format!(
                    "computed field {field} must be a string"
                ))
            })
        })
        .transpose()
}

fn bool_field(value: &Value, field: &str) -> Result<Option<bool>, ComputedFieldError> {
    value
        .get(field)
        .map(|raw| {
            raw.as_bool().ok_or_else(|| {
                ComputedFieldError::InvalidParameter(format!(
                    "computed field {field} must be a boolean"
                ))
            })
        })
        .transpose()
}

#[derive(Debug, Error)]
pub enum ComputedFieldError {
    #[error("unsupported computed field operation: {0}")]
    UnsupportedOperation(String),
    #[error("unknown computed field source: {0}")]
    UnknownField(String),
    #[error("invalid computed field parameter: {0}")]
    InvalidParameter(String),
    #[error("computed history resource failure: {0}")]
    Resource(String),
}

pub(crate) fn compute_fields(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &[String],
    rows: usize,
    cols: usize,
    specs: &[ComputedFieldSpec],
) -> Result<BTreeMap<String, StoredField>, ComputedFieldError> {
    compute_fields_with_calendars(close, market_fields, dates, rows, cols, specs, None)
}

pub(crate) fn compute_fields_with_calendars(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &[String],
    rows: usize,
    cols: usize,
    specs: &[ComputedFieldSpec],
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<BTreeMap<String, StoredField>, ComputedFieldError> {
    let prepared = prepare_computed_fields_with_calendars(
        close,
        market_fields,
        dates,
        rows,
        cols,
        specs,
        asset_calendars,
    )?;
    prepared
        .dependency_plan
        .validate_materialized_fields(&prepared.fields)?;
    Ok(prepared.fields)
}

pub(crate) struct PreparedComputedFields {
    pub(crate) fields: BTreeMap<String, StoredField>,
    pub(crate) dependency_plan: dependency_plan::DependencyPlan,
}

pub(crate) trait FieldStorage: AsRef<[f64]> {
    fn retain_history(&self) -> Result<StoredField, String>;
}
impl FieldStorage for Vec<f64> {
    fn retain_history(&self) -> Result<StoredField, String> {
        NumericHistory::from_slice(self).map(StoredField::new)
    }
}
impl FieldStorage for StoredField {
    fn retain_history(&self) -> Result<StoredField, String> {
        Ok(self.clone())
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn prepare_computed_fields_backed_with_calendars<F: FieldStorage>(
    close: &[f64],
    market_fields: &BTreeMap<String, F>,
    dates: &DateView<'_>,
    rows: usize,
    cols: usize,
    specs: &[ComputedFieldSpec],
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<PreparedComputedFields, ComputedFieldError> {
    if cols > 65_536 || market_fields.len() > 128 || specs.len() > 128 {
        return Err(ComputedFieldError::Resource(
            "computed_history_resource_error: field metadata budget exceeded".into(),
        ));
    }
    if let Some(calendars) = asset_calendars {
        if calendars.len() != cols {
            return Err(ComputedFieldError::InvalidParameter(format!(
                "asset_calendars length {} does not match cols {cols}",
                calendars.len()
            )));
        }
    }
    let expected_len = rows
        .checked_mul(cols)
        .ok_or_else(|| ComputedFieldError::Resource("history dimensions overflow".into()))?;
    let mut fields = market_fields
        .iter()
        .map(|(name, values)| {
            Ok((
                name.trim().to_lowercase(),
                values
                    .retain_history()
                    .map_err(ComputedFieldError::Resource)?,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, ComputedFieldError>>()?;
    for (name, values) in &fields {
        if values.len() != expected_len {
            return Err(ComputedFieldError::InvalidParameter(format!(
                "{name} length {} does not match {expected_len}",
                values.len()
            )));
        }
    }
    let shared_close = fields
        .values()
        .find(|values| values.len() == close.len() && values.as_slice().as_ptr() == close.as_ptr())
        .cloned();
    let close_values = match shared_close {
        Some(values) => values,
        None => StoredField::new(
            NumericHistory::from_slice(close).map_err(ComputedFieldError::Resource)?,
        ),
    };
    fields.insert("close".to_string(), close_values);
    let initial_fields = fields.keys().cloned().collect::<Vec<_>>();
    let namespace = market_fields
        .keys()
        .map(|name| (name.clone(), Vec::<f64>::new()))
        .collect();
    let mut dependency_plan =
        dependency_plan::DependencyPlan::from_specs(&namespace, &initial_fields, &[])?;
    for (spec_index, spec) in specs.iter().enumerate() {
        let name = spec.name.trim().to_lowercase();
        if name.is_empty() {
            return Err(ComputedFieldError::InvalidParameter(
                "computed field name is required".to_string(),
            ));
        }
        if fields.contains_key(&name) {
            return Err(ComputedFieldError::InvalidParameter(format!(
                "computed field name already exists: {name}"
            )));
        }
        let op = spec.op.trim().to_lowercase();
        let values = if op == "indicator.formula" {
            spec.formula_inputs()?;
            crate::formula_indicator::evaluate(
                spec.expression.as_deref().expect("validated expression"),
                &spec.formula_parameters, &fields, rows, cols,
            )?
        } else if op == "return.period_to_date" || op.starts_with("indicator.") || op.starts_with("rolling.") {
            indicators::compute(&op, spec, &fields, dates, rows, cols, asset_calendars)?
        } else if op.starts_with("math.") {
            math::compute(&op, spec, &fields, expected_len)?
        } else if op.starts_with("transform.") {
            transforms::compute(&op, spec, &fields, rows, cols)?
        } else if cross_asset::is_cross_asset(&op) {
            cross_asset::compute(&op, &spec.cross_asset, &fields, rows, cols)?
        } else if op.starts_with("cross_section.") {
            cross_section::compute(&op, spec, &fields, rows, cols)?
        } else {
            return Err(ComputedFieldError::UnsupportedOperation(op));
        };
        dependency_plan.observe_for_production(spec_index, spec)?;
        fields.insert(name, StoredField::new(values));
    }
    dependency_plan.validate_materialized_fields(&fields)?;
    Ok(PreparedComputedFields {
        fields,
        dependency_plan,
    })
}

#[cfg(test)]
pub(crate) fn prepare_computed_fields(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &[String],
    rows: usize,
    cols: usize,
    specs: &[ComputedFieldSpec],
) -> Result<PreparedComputedFields, ComputedFieldError> {
    prepare_computed_fields_with_calendars(close, market_fields, dates, rows, cols, specs, None)
}

pub(crate) fn prepare_computed_fields_with_calendars(
    close: &[f64],
    market_fields: &BTreeMap<String, Vec<f64>>,
    dates: &[String],
    rows: usize,
    cols: usize,
    specs: &[ComputedFieldSpec],
    asset_calendars: Option<&[ExchangeCalendar]>,
) -> Result<PreparedComputedFields, ComputedFieldError> {
    prepare_computed_fields_backed_with_calendars(
        close,
        market_fields,
        &DateView::Slice(dates),
        rows,
        cols,
        specs,
        asset_calendars,
    )
}

pub(crate) enum DateView<'a> {
    Slice(&'a [String]),
    Chunked(&'a crate::arrow_table::StringColumn),
}
impl DateView<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Slice(v) => v.len(),
            Self::Chunked(v) => v.len(),
        }
    }
    fn at(&self, row: usize) -> &str {
        match self {
            Self::Slice(v) => v[row].as_str(),
            Self::Chunked(v) => v.get(row).unwrap_or(""),
        }
    }
}

pub(crate) fn field<'a>(
    fields: &'a BTreeMap<String, StoredField>,
    name: &str,
) -> Result<&'a [f64], ComputedFieldError> {
    let key = name.trim().to_lowercase();
    fields
        .get(&key)
        .map(StoredField::as_slice)
        .ok_or(ComputedFieldError::UnknownField(key))
}

fn scalar_or_field<'a>(
    fields: &'a BTreeMap<String, StoredField>,
    source: Option<&str>,
    value: Option<f64>,
    len: usize,
) -> Result<Box<dyn Iterator<Item = f64> + 'a>, ComputedFieldError> {
    if let Some(name) = source {
        return Ok(Box::new(field(fields, name)?.iter().copied()));
    }
    value
        .map(|value| Box::new(std::iter::repeat_n(value, len)) as Box<dyn Iterator<Item = f64>>)
        .ok_or_else(|| {
            ComputedFieldError::InvalidParameter("right_source or value is required".into())
        })
}

fn collect_history(
    values: impl IntoIterator<Item = f64>,
    len: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    NumericHistory::from_iter(values, len).map_err(ComputedFieldError::Resource)
}
fn collect_history_result(
    values: impl IntoIterator<Item = Result<f64, ComputedFieldError>>,
    len: usize,
) -> Result<NumericHistory, ComputedFieldError> {
    let mut output = NumericHistory::filled(len, f64::NAN).map_err(ComputedFieldError::Resource)?;
    let mut seen = 0;
    for value in values {
        if seen >= len {
            return Err(ComputedFieldError::Resource(
                "iterator exceeds declared length".into(),
            ));
        }
        output[seen] = value?;
        seen += 1;
    }
    if seen != len {
        return Err(ComputedFieldError::Resource(
            "iterator shorter than declared length".into(),
        ));
    }
    Ok(output)
}
pub(crate) fn nan_history(rows: usize, cols: usize) -> Result<NumericHistory, ComputedFieldError> {
    let len = rows
        .checked_mul(cols)
        .ok_or_else(|| ComputedFieldError::Resource("history dimensions overflow".into()))?;
    NumericHistory::filled(len, f64::NAN).map_err(ComputedFieldError::Resource)
}

pub(crate) fn quantile(sorted: &[f64], q: f64) -> f64 {
    let position = q.clamp(0.0, 1.0) * (sorted.len() - 1) as f64;
    let lower = position.floor() as usize;
    let upper = position.ceil() as usize;
    sorted[lower] + (sorted[upper] - sorted[lower]) * (position - lower as f64)
}

#[cfg(test)]
mod tests {
    #[test]
    fn cross_asset_uses_both_clocks_and_never_returns_an_infinite_ratio() {
        let symbols = ["XLP", "SPY", "XLY"].map(str::to_owned);
        let specs = materialize_computed_field_specs(
            &[serde_json::json!({
                "name":"ratio", "op":"cross_asset.ratio",
                "numerator_symbol":"XLY", "denominator_symbol":"XLP"
            })],
            &BTreeMap::new(),
            &symbols,
        ).unwrap();
        let dates = ["2026-12-03", "2026-12-04", "2026-12-07"].map(str::to_owned);
        for (denominator, numerator) in [
            (0., 108.), (-1., 108.), (60., f64::INFINITY), (f64::NAN, 108.),
            (f64::MIN_POSITIVE, f64::MAX),
        ] {
            let prices = [60., 90., 108., denominator, 91., numerator, 60., 92., 114.];
            let fields = compute_fields(&prices, &BTreeMap::new(), &dates, 3, 3, &specs).unwrap();
            assert_eq!(&fields["ratio"][..3], &[1.8; 3]);
            assert!(fields["ratio"][3..6].iter().all(|v| v.is_nan()));
            assert_eq!(&fields["ratio"][6..], &[1.9; 3]);
            let raw = vec![Some(9), Some(2), Some(7), Some(10), Some(11), Some(12),
                           Some(13), Some(14), None];
            let clocks = availability::derived_clocks(
                BTreeMap::from([("close".into(), raw)]), &dates, &specs, &fields, 3, None,
            ).unwrap();
            assert_eq!(&clocks["ratio"][..3], &[Some(9); 3]);
            assert_eq!(&clocks["ratio"][3..], &[None; 6]);
        }
    }

    #[test]
    fn period_clock_includes_delayed_base_even_when_current_price_is_already_available() {
        use super::{availability::derived_clocks, ComputedFieldSpec};
        use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
        use std::collections::BTreeMap;

        let spec: ComputedFieldSpec = serde_json::from_value(serde_json::json!({
            "name": "mtd", "op": "return.period_to_date", "source": "close", "sampling": "month"
        })).unwrap();
        let dates = ["2024-06-28", "2024-07-01", "2024-07-02"].map(str::to_owned);
        let calendar = ExchangeCalendar::new(ExchangeCalendarId::Xnys);
        for (base, expected) in [(Some(103), Some(103)), (Some(60), Some(80)), (None, None)] {
            let input = BTreeMap::from([("close".to_owned(), vec![base, Some(70), Some(80)])]);
            let out = derived_clocks(input, &dates, std::slice::from_ref(&spec),
                &BTreeMap::new(), 1, Some(std::slice::from_ref(&calendar))).unwrap();
            assert_eq!(out["mtd"][2], expected);
        }
    }

    use super::*;

    #[test]
    fn exact_sorted_windows_keep_known_quantiles_warmup_and_future_prefix() {
        let mut median = spec("median4", "rolling.median", "close");
        median.period = Some(4);
        let mut percentile = spec("p25", "indicator.percentile", "close");
        percentile.period = Some(4);
        percentile.percentile = Some(25.0);
        let source = [9.0, 1.0, 6.0, 3.0, -1.0, f64::NAN];
        let specs = [median, percentile];
        let actual =
            compute_fields(&source, &BTreeMap::new(), &[], source.len(), 1, &specs).unwrap();
        assert!(actual["median4"][..3].iter().all(|value| value.is_nan()));
        assert_eq!(actual["median4"][3..5], [4.5, 2.0]);
        assert_eq!(actual["p25"][3..5], [2.5, 0.5]);
        assert!(actual["median4"][5].is_nan());
        let mut future = source.to_vec();
        future.extend([1e20, -1e20]);
        let extended =
            compute_fields(&future, &BTreeMap::new(), &[], future.len(), 1, &specs).unwrap();
        for name in ["median4", "p25"] {
            assert_eq!(
                actual[name]
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>(),
                extended[name][..source.len()]
                    .iter()
                    .map(|value| value.to_bits())
                    .collect::<Vec<_>>()
            );
        }
    }

    fn spec(name: &str, op: &str, source: &str) -> ComputedFieldSpec {
        ComputedFieldSpec {
            name: name.to_string(),
            op: op.to_string(),
            source: Some(source.to_string()),
            ..ComputedFieldSpec::default()
        }
    }

    #[test]
    fn recursive_rsi_clock_keeps_seed_and_restarts_after_missing_prices() {
        let prices = [1., 2., 3., 4., f64::NAN, 5., 6., 7.];
        let dates: Vec<_> = (1..=8).map(|d| format!("2024-01-{d:02}")).collect();
        let mut rsi = spec("oscillator", "indicator.rsi", "close");
        rsi.period = Some(2);
        rsi.smoothing = Some("wilder".into());
        let specs = [rsi];
        let fields = compute_fields(&prices, &BTreeMap::new(), &dates, 8, 1, &specs).unwrap();
        for (seed, expected) in [(Some(99), Some(99)), (None, None)] {
            let raw = vec![seed, Some(2), Some(3), Some(4), None, Some(6), Some(7), Some(8)];
            let clocks = super::availability::derived_clocks(
                BTreeMap::from([("close".into(), raw)]), &dates, &specs, &fields, 1, None,
            ).unwrap();
            assert_eq!(clocks["oscillator"], [None, None, expected, expected, None, None, None, Some(8)]);
        }
    }

    #[test]
    fn one_change_rsi_drops_zero_weight_history_from_clock() {
        let dates = ["2024-01-02", "2024-01-03", "2024-01-04"].map(str::to_owned);
        let mut rsi = spec("rsi", "indicator.rsi", "close");
        rsi.period = Some(1);
        rsi.smoothing = Some("wilder".into());
        let specs = [rsi];
        let fields = compute_fields(&[1., 2., 1.], &BTreeMap::new(), &dates, 3, 1, &specs).unwrap();
        let clocks = super::availability::derived_clocks(
            BTreeMap::from([("close".into(), vec![None, Some(2), Some(3)])]), &dates, &specs, &fields, 1, None,
        ).unwrap();
        assert_eq!(clocks["rsi"], [None, None, Some(3)]);
    }

    #[test]
    fn dependency_plan_closes_chained_condition_and_preserves_raw_leaves() {
        let market_fields = BTreeMap::from([(String::from("high"), vec![1.0])]);
        let mut sma = spec("sma3", "indicator.sma", "close");
        sma.period = Some(3);
        let mut lag = spec("lag1", "transform.lag", "sma3");
        lag.period = Some(1);
        let specs = vec![sma, lag];
        let plan = dependency_plan::DependencyPlan::from_specs(
            &market_fields,
            &["close".to_string(), "high".to_string()],
            &specs,
        )
        .expect("dependency plan should build");
        let condition = serde_json::json!({
            "op": "all",
            "nodes": [
                {"left": "lag1", "op": "crosses_above", "right": 0.0},
                {"left": "lag1", "op": "gt", "right_field": "high"}
            ]
        });

        let closure = plan
            .closure_for_condition(&condition)
            .expect("condition closure");
        assert_eq!(closure.computed_fields, vec!["sma3", "lag1"]);
        assert_eq!(closure.raw_fields, vec!["close", "high"]);
        assert!(closure.temporal_requirements.iter().any(|requirement| {
            matches!(
                requirement,
                dependency_plan::TemporalRequirement::Lag { field, periods }
                    if field == "sma3" && *periods == 1
            )
        }));
        assert!(closure.temporal_requirements.iter().any(|requirement| {
            matches!(
                requirement,
                dependency_plan::TemporalRequirement::PreviousRow { field }
                    if field == "lag1"
            )
        }));
    }

    #[test]
    fn dependency_plan_accepts_existing_daily_rank_condition_type() {
        let mut sma = spec("sma3", "indicator.sma", "close");
        sma.period = Some(3);
        let mut lag = spec("lag1", "transform.lag", "sma3");
        lag.period = Some(1);
        let plan = dependency_plan::DependencyPlan::from_specs(
            &BTreeMap::new(),
            &["close".to_string()],
            &[sma, lag],
        )
        .expect("typed condition plan should build");
        let condition = crate::daily_rank::DailyRankConditionInput {
            left: Some("lag1".to_string()),
            op: Some("crosses_above".to_string()),
            right: Some(0.0),
            ..Default::default()
        };
        let closure = plan
            .closure_for_condition(&condition)
            .expect("typed condition closure");
        assert_eq!(closure.computed_fields, vec!["sma3", "lag1"]);
        assert_eq!(closure.raw_fields, vec!["close"]);
        assert!(closure.temporal_requirements.iter().any(|requirement| {
            matches!(
                requirement,
                dependency_plan::TemporalRequirement::PreviousRow { field }
                    if field == "lag1"
            )
        }));
    }

    #[test]
    fn dependency_plan_ignores_scalar_operands_and_unused_nodes() {
        let mut used = spec("used", "math.add", "close");
        used.value = Some(2.0);
        let mut unused = spec("unused", "indicator.sma", "missing_raw");
        unused.period = Some(3);
        let plan = dependency_plan::DependencyPlan::from_specs(
            &BTreeMap::new(),
            &["close".to_string()],
            &[used, unused],
        )
        .expect("plan should preserve unresolved unused nodes");

        let closure = plan
            .closure_for_roots(&["used"])
            .expect("used root closure");
        assert_eq!(closure.computed_fields, vec!["used"]);
        assert_eq!(closure.raw_fields, vec!["close"]);
        assert!(!closure.computed_fields.contains(&"unused".to_string()));
        assert!(!closure.raw_fields.contains(&"2".to_string()));
    }

    #[test]
    fn production_preparation_returns_the_plan_used_by_compute_fields() {
        let mut sma = spec("sma3", "indicator.sma", "close");
        sma.period = Some(3);
        let mut lag = spec("lag1", "transform.lag", "sma3");
        lag.period = Some(1);
        let specs = vec![sma, lag];
        let prepared =
            prepare_computed_fields(&[1.0, 2.0, 3.0, 4.0], &BTreeMap::new(), &[], 4, 1, &specs)
                .expect("production preparation should succeed");
        let closure = prepared
            .dependency_plan
            .closure_for_roots(&["lag1"])
            .expect("prepared plan should query the production root");
        assert_eq!(closure.computed_fields, vec!["sma3", "lag1"]);
        assert_eq!(prepared.fields["lag1"].len(), 4);
        assert!(prepared.fields["lag1"][3].is_finite());
        let legacy = compute_fields(&[1.0, 2.0, 3.0, 4.0], &BTreeMap::new(), &[], 4, 1, &specs)
            .expect("legacy wrapper should succeed");
        assert_eq!(legacy["lag1"].len(), prepared.fields["lag1"].len());
        for (legacy, prepared) in legacy["lag1"].iter().zip(&prepared.fields["lag1"]) {
            assert_eq!(legacy.is_nan(), prepared.is_nan());
            if legacy.is_finite() {
                assert_eq!(legacy, prepared);
            }
        }
    }

    #[test]
    fn production_preparation_keeps_valid_unused_nan_node_out_of_root_closure() {
        let mut used = spec("used", "math.add", "close");
        used.value = Some(1.0);
        let mut unused = spec("unused", "indicator.sma", "close");
        unused.period = Some(10);
        let specs = vec![used, unused];
        let prepared =
            prepare_computed_fields(&[1.0, 2.0, 3.0, 4.0], &BTreeMap::new(), &[], 4, 1, &specs)
                .expect("valid long-lookback node should prepare");
        assert!(prepared.fields["unused"].iter().all(|value| value.is_nan()));
        let closure = prepared
            .dependency_plan
            .closure_for_roots(&["used"])
            .expect("used root closure");
        assert_eq!(closure.computed_fields, vec!["used"]);
        assert_eq!(closure.raw_fields, vec!["close"]);
        let legacy = compute_fields(&[1.0, 2.0, 3.0, 4.0], &BTreeMap::new(), &[], 4, 1, &specs)
            .expect("legacy wrapper should preserve the valid unused node");
        assert!(legacy["unused"].iter().all(|value| value.is_nan()));
        assert_eq!(legacy["used"], prepared.fields["used"]);
    }

    #[test]
    fn dependency_plan_keeps_invalid_order_duplicate_and_unsupported_errors_on_wrapper() {
        let forward = spec("first", "math.negate", "later");
        assert!(matches!(
            compute_fields(&[1.0], &BTreeMap::new(), &[], 1, 1, &[forward]),
            Err(ComputedFieldError::UnknownField(name)) if name == "later"
        ));
        let cycle = vec![spec("a", "math.negate", "b"), spec("b", "math.negate", "a")];
        assert!(matches!(
            compute_fields(&[1.0], &BTreeMap::new(), &[], 1, 1, &cycle),
            Err(ComputedFieldError::UnknownField(name)) if name == "b"
        ));
        let duplicate = spec("close", "math.negate", "close");
        assert!(matches!(
            compute_fields(&[1.0], &BTreeMap::new(), &[], 1, 1, &[duplicate]),
            Err(ComputedFieldError::InvalidParameter(message))
                if message == "computed field name already exists: close"
        ));
        let unsupported = spec("unsupported", "opaque.future", "missing");
        assert!(matches!(
            compute_fields(&[1.0], &BTreeMap::new(), &[], 1, 1, &[unsupported]),
            Err(ComputedFieldError::UnsupportedOperation(operation))
                if operation == "opaque.future"
        ));
    }

    #[test]
    fn r2_sparse_prehistory_calendar_rank_remains_unavailable() {
        use crate::exchange_calendar::{calendars_for_ids, ExchangeCalendarId};
        let dates = vec!["2024-01-31".into(),"2024-02-29".into(),"2024-03-28".into()];
        let mut score = spec("score","indicator.calendar_return","close");
        score.sampling=Some("month_end".into()); score.start_lag=Some(2); score.end_lag=Some(1);
        let cals = calendars_for_ids(&[ExchangeCalendarId::Xnys, ExchangeCalendarId::Xnys]);
        let fields=compute_fields_with_calendars(&[100.0,f64::NAN,120.0,110.0,108.0,115.0],&BTreeMap::new(),&dates,3,2,&[score],Some(&cals)).unwrap();
        assert!((fields["score"][4]-0.2).abs()<1e-12);
        assert!(fields["score"][5].is_nan());
    }

    #[test]
    fn composes_recent_return_and_twelve_to_one_style_score() {
        use crate::exchange_calendar::{calendars_for_ids, ExchangeCalendarId};
        let dates = vec![
            "2024-01-31".to_string(),
            "2024-02-29".to_string(),
            "2024-03-28".to_string(),
        ];
        let mut recent = spec("recent_return", "indicator.calendar_return", "close");
        recent.sampling = Some("month_end".to_string());
        recent.start_lag = Some(1);
        recent.end_lag = Some(0);

        let mut twelve_to_one = spec("twelve_to_one", "indicator.calendar_return", "close");
        twelve_to_one.sampling = Some("month_end".to_string());
        twelve_to_one.start_lag = Some(2);
        twelve_to_one.end_lag = Some(1);

        let mut one_plus_recent = spec("one_plus_recent", "math.add", "recent_return");
        one_plus_recent.value = Some(1.0);

        let mut adjusted = spec("adjusted", "math.multiply", "one_plus_recent");
        adjusted.right_source = Some("twelve_to_one".to_string());

        let cals = calendars_for_ids(&[ExchangeCalendarId::Xnys]);
        let fields = compute_fields_with_calendars(
            &[100.0, 120.0, 108.0],
            &BTreeMap::new(),
            &dates,
            3,
            1,
            &[recent, twelve_to_one, one_plus_recent, adjusted],
            Some(&cals),
        )
        .expect("computed field chain should succeed");

        assert!((fields["recent_return"][2] + 0.1).abs() < 1e-12);
        assert!((fields["twelve_to_one"][2] - 0.2).abs() < 1e-12);
        assert!((fields["adjusted"][2] - 0.18).abs() < 1e-12);
    }

    #[test]
    fn m2_mid_month_final_bar_returns_nan_under_all_calendars() {
        use crate::exchange_calendar::{calendars_for_ids, ExchangeCalendarId};
        let dates = vec![
            "2024-01-31".to_string(),
            "2024-02-29".to_string(),
            "2024-03-15".to_string(),
        ];
        let mut score = spec("score", "indicator.calendar_return", "close");
        score.sampling = Some("month_end".to_string());
        score.start_lag = Some(2);
        score.end_lag = Some(1);

        for cal_id in [
            ExchangeCalendarId::Crypto247,
            ExchangeCalendarId::WeekdayOnly,
            ExchangeCalendarId::Xnys,
            ExchangeCalendarId::Xhkg,
            ExchangeCalendarId::Explicit,
        ] {
            let cals = calendars_for_ids(&[cal_id]);
            let fields = compute_fields_with_calendars(
                &[100.0, 120.0, 108.0],
                &BTreeMap::new(),
                &dates,
                3,
                1,
                std::slice::from_ref(&score),
                Some(&cals),
            )
            .expect("mid-month final bar should compute cleanly");
            assert!(
                fields["score"][2].is_nan(),
                "mid-month final bar 2024-03-15 must not be month-end for {:?}",
                cal_id
            );
        }
    }

    #[test]
    fn m2_mixed_multi_asset_portfolio_applies_per_asset_calendars() {
        use crate::exchange_calendar::{calendars_for_ids, ExchangeCalendarId};
        // 2024-03-28 is month-end for XNYS (Good Friday 2024-03-29), NOT for CRYPTO_24_7.
        let dates = vec![
            "2024-01-31".to_string(),
            "2024-02-29".to_string(),
            "2024-03-28".to_string(),
        ];
        let mut score = spec("score", "indicator.calendar_return", "close");
        score.sampling = Some("month_end".to_string());
        score.start_lag = Some(2);
        score.end_lag = Some(1);

        // Col 0 = AAPL (XNYS), Col 1 = BTCUSDT (CRYPTO_24_7)
        let cals = calendars_for_ids(&[ExchangeCalendarId::Xnys, ExchangeCalendarId::Crypto247]);
        let fields = compute_fields_with_calendars(
            &[100.0, 200.0, 120.0, 250.0, 108.0, 300.0],
            &BTreeMap::new(),
            &dates,
            3,
            2,
            &[score],
            Some(&cals),
        )
        .expect("mixed multi-asset calendar_return should succeed");

        assert!(
            (fields["score"][4] - 0.2).abs() < 1e-12,
            "AAPL (XNYS) must treat 2024-03-28 as month-end"
        );
        assert!(
            fields["score"][5].is_nan(),
            "BTCUSDT (CRYPTO_24_7) must NOT treat 2024-03-28 as month-end"
        );
    }

    #[test]
    fn m2_xhkg_typhoon_override_and_explicit_custom_calendar_month_end() {
        use crate::exchange_calendar::{parse_strict_iso_date, ExchangeCalendarId};
        use std::collections::BTreeSet;

        // XHKG with extra_holidays: ["2024-09-30"] -> 2024-09-27 IS month-end!
        let dates = vec![
            "2024-07-31".to_string(),
            "2024-08-30".to_string(),
            "2024-09-27".to_string(),
        ];
        let mut score = spec("score", "indicator.calendar_return", "close");
        score.sampling = Some("month_end".to_string());
        score.start_lag = Some(2);
        score.end_lag = Some(1);

        let xhkg_base = ExchangeCalendar::new(ExchangeCalendarId::Xhkg);
        let xhkg_typhoon = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Xhkg,
            BTreeSet::from([parse_strict_iso_date("2024-09-30").unwrap()]),
            BTreeSet::new(),
        );
        let fields = compute_fields_with_calendars(
            &[100.0, 100.0, 125.0, 125.0, 130.0, 130.0],
            &BTreeMap::new(),
            &dates,
            3,
            2,
            std::slice::from_ref(&score),
            Some(&[xhkg_base, xhkg_typhoon]),
        )
        .expect("XHKG override test should succeed");
        assert!(
            fields["score"][4].is_nan(),
            "base XHKG should not treat 2024-09-27 as month-end"
        );
        assert!(
            (fields["score"][5] - 0.25).abs() < 1e-12,
            "XHKG with 2024-09-30 typhoon holiday must treat 2024-09-27 as month-end"
        );

        // EXPLICIT calendar: mark 2024-03-29 holiday and 2024-03-30 (Sat) trading day
        let explicit_cal = ExchangeCalendar::with_overrides(
            ExchangeCalendarId::Explicit,
            BTreeSet::from([parse_strict_iso_date("2024-03-29").unwrap()]),
            BTreeSet::from([parse_strict_iso_date("2024-03-30").unwrap()]),
        );
        let dates_explicit = vec![
            "2024-01-31".to_string(),
            "2024-02-29".to_string(),
            "2024-03-30".to_string(),
        ];
        let fields_explicit = compute_fields_with_calendars(
            &[100.0, 110.0, 121.0],
            &BTreeMap::new(),
            &dates_explicit,
            3,
            1,
            &[score],
            Some(&[explicit_cal]),
        )
        .expect("EXPLICIT calendar test should succeed");
        assert!((fields_explicit["score"][2] - 0.1).abs() < 1e-12);
    }

    #[test]
    fn rolling_and_transform_operations_respect_asset_columns() {
        let dates = (1..=3)
            .map(|day| format!("2024-01-0{day}"))
            .collect::<Vec<_>>();
        let mut rolling = spec("rolling_sum", "rolling.sum", "close");
        rolling.period = Some(2);
        let mut lagged = spec("lagged", "transform.lag", "rolling_sum");
        lagged.period = Some(1);
        let mut selected = spec("selected", "transform.where", "close");
        selected.condition = Some("gt".to_string());
        selected.value = Some(3.0);
        selected.true_source = Some("lagged".to_string());
        selected.false_value = Some(0.0);

        let fields = compute_fields(
            &[1.0, 10.0, 2.0, 20.0, 4.0, 40.0],
            &BTreeMap::new(),
            &dates,
            3,
            2,
            &[rolling, lagged, selected],
        )
        .expect("rolling transform chain should succeed");

        assert_eq!(fields["rolling_sum"][2..], [3.0, 30.0, 6.0, 60.0]);
        assert!(fields["lagged"][2].is_nan());
        assert_eq!(fields["lagged"][4..], [3.0, 30.0]);
        assert_eq!(fields["selected"][4..], [3.0, 30.0]);
    }

    #[test]
    fn cross_section_rank_is_calculated_within_each_date() {
        let mut descending = spec("rank", "cross_section.rank", "close");
        descending.ascending = Some(false);
        descending.method = Some("average".to_string());
        let fields = compute_fields(
            &[30.0, 10.0, 20.0, 2.0, 3.0, 1.0],
            &BTreeMap::new(),
            &["2024-01-01".to_string(), "2024-01-02".to_string()],
            2,
            3,
            &[descending],
        )
        .expect("cross-sectional rank should succeed");

        assert_eq!(fields["rank"], [1.0, 3.0, 2.0, 2.0, 1.0, 3.0]);
    }

    #[test]
    fn runtime_rejects_unmaterialized_registry_defaults() {
        let error = compute_fields(
            &[1.0, 2.0, 3.0],
            &BTreeMap::new(),
            &[
                "2024-01-01".to_string(),
                "2024-01-02".to_string(),
                "2024-01-03".to_string(),
            ],
            3,
            1,
            &[spec("macd", "indicator.macd", "close")],
        )
        .unwrap_err();

        assert!(matches!(
            error,
            ComputedFieldError::InvalidParameter(message)
                if message == "indicator.macd requires fastperiod"
        ));
    }
}
