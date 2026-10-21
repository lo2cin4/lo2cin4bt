//! Typed access to the already validated in-memory runtime tables.

use super::*;
#[cfg(test)]
use polars::io::parquet::read::ParquetReader;
#[cfg(test)]
use std::{fs::File, path::Path};

pub(super) fn read_bundle_table(
    bundle: &RuntimeMarketDataBundle,
    role: &str,
) -> Result<DataFrame, EngineRuntimeError> {
    let table = bundle
        .tables
        .get(role)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!("{role} table is missing")))?;
    if let Some(frame) = &table.frame {
        if frame.height() != table.row_count || frame.height() != bundle.row_count {
            return Err(EngineRuntimeError::MarketData(format!(
                "{role} in-memory row_count does not match bundle manifest"
            )));
        }
        return Ok(frame.clone());
    }
    #[cfg(test)]
    {
        let path = table.path.as_deref().ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(format!("{role} table requires parquet path"))
        })?;
        let frame = read_parquet(path)?;
        if frame.height() != table.row_count || frame.height() != bundle.row_count {
            return Err(EngineRuntimeError::MarketData(format!(
                "{role} parquet row_count does not match bundle manifest"
            )));
        }
        Ok(frame)
    }
    #[cfg(not(test))]
    Err(EngineRuntimeError::InvalidBundle(format!(
        "{role} validated runtime frame is missing"
    )))
}

pub(super) fn required_frame<'a>(
    frames: &'a BTreeMap<String, DataFrame>,
    name: &str,
) -> Result<&'a DataFrame, EngineRuntimeError> {
    frames
        .get(name)
        .ok_or_else(|| EngineRuntimeError::InvalidBundle(format!("{name} frame is missing")))
}

pub(super) fn table_string_column(
    frame: &DataFrame,
    column: &str,
) -> Result<Vec<String>, EngineRuntimeError> {
    Ok(table_string_values(frame, column)?
        .iter().flatten().map(str::to_string).collect())
}

pub(super) fn table_string_values<'a>(
    frame: &'a DataFrame,
    column: &str,
) -> Result<&'a StringChunked, EngineRuntimeError> {
    let source = frame
        .column(column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if source.dtype() != &DataType::String {
        return Err(EngineRuntimeError::MarketData(format!(
            "execution_timeline column {column} must use the v2 String transport"
        )));
    }
    let values = source
        .str()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    // Preserve the original all-null preflight before any timestamp parsing.
    if values.null_count() != 0 {
        return Err(EngineRuntimeError::MarketData(format!("{column} contains a null value")));
    }
    Ok(values)
}

#[cfg(test)]
pub(super) fn table_timestamp_column(
    frame: &DataFrame,
    column: &str,
) -> Result<Vec<String>, EngineRuntimeError> {
    Ok(table_timestamp_values(frame, column)?
        .iter().flatten()
        .map(str::to_string).collect())
}

pub(super) fn table_timestamp_values<'a>(
    frame: &'a DataFrame, column: &str,
) -> Result<&'a StringChunked, EngineRuntimeError> {
    let values = table_string_values(frame, column)?;
    for value in values.iter().flatten() {
        parse_utc_nanos(value).map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    }
    Ok(values)
}

pub(super) fn table_u64_column(
    frame: &DataFrame,
    column: &str,
) -> Result<Vec<u64>, EngineRuntimeError> {
    let casted = frame
        .column(column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .cast(&DataType::UInt64)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    casted
        .u64()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .iter()
        .map(|value| {
            value.ok_or_else(|| {
                EngineRuntimeError::MarketData(format!("{column} contains a null value"))
            })
        })
        .collect()
}

pub(super) fn table_price_column(
    frame: &DataFrame,
    symbol: &str,
) -> Result<Vec<f64>, EngineRuntimeError> {
    close_prices(frame, &[symbol.to_string()]).map(|mut values| values.remove(0))
}

pub(super) fn table_numeric_column(
    frame: &DataFrame,
    column: &str,
) -> Result<Vec<f64>, EngineRuntimeError> {
    Ok(table_numeric_values(frame, column)?.f64()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .iter().flatten().collect())
}

pub(super) fn table_numeric_values(
    frame: &DataFrame, column: &str,
) -> Result<Column, EngineRuntimeError> {
    let casted = frame
        .column(column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .cast(&DataType::Float64)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if casted
        .f64()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .iter()
        .any(|value| !value.is_some_and(f64::is_finite)) {
        return Err(EngineRuntimeError::MarketData(format!(
            "feature table contains invalid value for {column}"
        )));
    }
    Ok(casted)
}

pub(super) fn table_reference_numeric_column(
    frame: &DataFrame,
    column: &str,
    table_kind: RuntimeMarketDataTableKind,
) -> Result<Vec<f64>, EngineRuntimeError> {
    let allow_warmup_nan = match table_kind {
        RuntimeMarketDataTableKind::ReferenceBase => false,
        RuntimeMarketDataTableKind::ReferenceDerived => true,
        RuntimeMarketDataTableKind::Ordinary => {
            return Err(EngineRuntimeError::MarketData(format!(
                "ordinary feature table cannot use reference eligibility semantics: {column}"
            )));
        }
    };
    let eligibility_column = format!("{column}__eligible");
    let eligible = frame
        .column(&eligibility_column)
        .map_err(|_| {
            EngineRuntimeError::MarketData(format!(
                "reference feature table is missing eligibility evidence: {eligibility_column}"
            ))
        })?
        .bool()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    let casted = frame
        .column(column)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?
        .cast(&DataType::Float64)
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    let values = casted
        .f64()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    if eligible.len() != values.len() {
        return Err(EngineRuntimeError::MarketData(format!(
            "reference feature table columns have inconsistent lengths: {column}"
        )));
    }

    eligible
        .iter()
        .zip(values.iter())
        .enumerate()
        .map(|(row, (eligible, value))| match (eligible, value) {
            (Some(false), None) => Ok(f64::NAN),
            (Some(false), Some(_)) => Err(EngineRuntimeError::MarketData(format!(
                "ineligible reference feature must be null for {column} at row {row}"
            ))),
            (Some(true), Some(value)) if value.is_finite() => Ok(value),
            (Some(true), Some(value)) if allow_warmup_nan && value.is_nan() => Ok(value),
            (Some(true), Some(_)) => Err(EngineRuntimeError::MarketData(format!(
                "eligible reference feature contains an invalid value for {column} at row {row}"
            ))),
            (Some(true), None) => Err(EngineRuntimeError::MarketData(format!(
                "eligible reference feature must not be null for {column} at row {row}"
            ))),
            (None, _) => Err(EngineRuntimeError::MarketData(format!(
                "reference eligibility evidence contains null for {column} at row {row}"
            ))),
        })
        .collect()
}

pub(super) fn table_feature_column(
    frame: &DataFrame,
    field: &str,
    symbols: &[String],
) -> Result<Vec<f64>, EngineRuntimeError> {
    if frame.column(field).is_ok() {
        return table_numeric_column(frame, field);
    }
    let symbol = symbols
        .iter()
        .find(|symbol| frame.column(symbol).is_ok())
        .ok_or_else(|| {
            EngineRuntimeError::MarketData(format!(
                "feature table {field} has neither a {field} column nor a universe symbol column"
            ))
        })?;
    table_numeric_column(frame, symbol)
}

#[cfg(test)]
fn read_parquet(path: &str) -> Result<DataFrame, EngineRuntimeError> {
    let file = File::open(Path::new(path))
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))?;
    ParquetReader::new(file)
        .finish()
        .map_err(|error| EngineRuntimeError::MarketData(error.to_string()))
}
