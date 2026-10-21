//! Canonical Arrow logical-row hashing shared by every market-data ingress.

use crate::market_data_kernel::{
    validate_nfc, LogicalField, TableSpec, LOGICAL_ROW_DOMAIN, LOGICAL_ROW_HASH_ALGORITHM,
    MAX_TEXT_BYTES,
};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use sha2::{Digest, Sha256};

pub(crate) struct LogicalRecordBatchHasher {
    hasher: Sha256,
    spec: TableSpec,
}

impl LogicalRecordBatchHasher {
    pub(crate) fn new(ordered_fields: Vec<LogicalField>, row_count: usize) -> Result<Self, String> {
        let spec = TableSpec {
        source_derivation_input: None,
        stock_price_basis_policy: None,
            table_id: "market_data_ingress_batch".to_string(),
            role: "ingress".to_string(),
            transport: "arrow_record_batch".to_string(),
            path: String::new(),
            row_count,
            ordered_fields,
            logical_rows_hash_algorithm: LOGICAL_ROW_HASH_ALGORITHM.to_string(),
            logical_rows_hash: String::new(),
        };
        let mut hasher = Sha256::new();
        start_logical_row_hash(&mut hasher, &spec)?;
        Ok(Self { hasher, spec })
    }

    pub(crate) fn update_batch(&mut self, batch: &RecordBatch) -> Result<(), String> {
        if batch.num_columns() != self.spec.ordered_fields.len() {
            return Err(format!("{} Arrow field count mismatch", self.spec.table_id));
        }
        for row in 0..batch.num_rows() {
            hash_logical_row(&mut self.hasher, batch, row, &self.spec)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> String {
        format!("{:x}", self.hasher.finalize())
    }
}

pub(crate) fn logical_record_batch_hash(
    batch: &RecordBatch,
    ordered_fields: Vec<LogicalField>,
) -> Result<String, String> {
    let mut hasher = LogicalRecordBatchHasher::new(ordered_fields, batch.num_rows())?;
    hasher.update_batch(batch)?;
    Ok(hasher.finish())
}

pub(crate) fn start_logical_row_hash(hasher: &mut Sha256, spec: &TableSpec) -> Result<(), String> {
    hasher.update(LOGICAL_ROW_DOMAIN);
    hasher.update((spec.ordered_fields.len() as u32).to_be_bytes());
    for field in &spec.ordered_fields {
        for value in [&field.name, &field.arrow_type, &field.semantic_role] {
            validate_nfc(value)?;
            hash_length_prefixed(hasher, value.as_bytes());
        }
        hasher.update([u8::from(field.nullable)]);
    }
    hasher.update((spec.row_count as u64).to_be_bytes());
    Ok(())
}

pub(crate) fn hash_logical_row(
    hasher: &mut Sha256,
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
) -> Result<(), String> {
    for (index, field) in spec.ordered_fields.iter().enumerate() {
        let array = batch.column(index);
        if array.is_null(row) {
            if !field.nullable {
                return Err(format!(
                    "{}.{} contains null in a non-nullable field",
                    spec.table_id, field.name
                ));
            }
            hasher.update([0]);
            continue;
        }
        hasher.update([1]);
        match field.arrow_type.as_str() {
            "utf8" => {
                let value = string_value(array.as_ref(), row, &field.name)?;
                validate_nfc(value)?;
                if value.len() > MAX_TEXT_BYTES {
                    return Err(format!(
                        "{}.{} exceeds the UTF-8 string resource limit",
                        spec.table_id, field.name
                    ));
                }
                hash_length_prefixed(hasher, value.as_bytes());
            }
            "timestamp_ns_utc" => {
                hasher.update(timestamp_value(array.as_ref(), row, &field.name)?.to_be_bytes());
            }
            "float64" => {
                let mut value = float_value(array.as_ref(), row, &field.name)?;
                if !value.is_finite() {
                    return Err(format!(
                        "{}.{} contains non-finite data",
                        spec.table_id, field.name
                    ));
                }
                if value == 0.0 {
                    value = 0.0;
                }
                hasher.update(value.to_bits().to_be_bytes());
            }
            "int64" => {
                hasher.update(int_value(array.as_ref(), row, &field.name)?.to_be_bytes());
            }
            "bool" => {
                hasher.update([u8::from(bool_value(array.as_ref(), row, &field.name)?)]);
            }
            _ => {
                return Err(format!(
                    "unsupported Arrow logical type: {}",
                    field.arrow_type
                ));
            }
        }
    }
    Ok(())
}

fn hash_length_prefixed(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

pub(crate) fn string_value<'a>(
    array: &'a dyn Array,
    row: usize,
    name: &str,
) -> Result<&'a str, String> {
    array
        .as_any()
        .downcast_ref::<StringArray>()
        .map(|values| values.value(row))
        .ok_or_else(|| format!("{name} is not Arrow utf8"))
}

pub(crate) fn timestamp_value(array: &dyn Array, row: usize, name: &str) -> Result<i64, String> {
    array
        .as_any()
        .downcast_ref::<TimestampNanosecondArray>()
        .map(|values| values.value(row))
        .ok_or_else(|| format!("{name} is not Arrow timestamp[ns, UTC]"))
}

pub(crate) fn float_value(array: &dyn Array, row: usize, name: &str) -> Result<f64, String> {
    array
        .as_any()
        .downcast_ref::<Float64Array>()
        .map(|values| values.value(row))
        .ok_or_else(|| format!("{name} is not Arrow float64"))
}

pub(crate) fn int_value(array: &dyn Array, row: usize, name: &str) -> Result<i64, String> {
    array
        .as_any()
        .downcast_ref::<Int64Array>()
        .map(|values| values.value(row))
        .ok_or_else(|| format!("{name} is not Arrow int64"))
}

pub(crate) fn bool_value(array: &dyn Array, row: usize, name: &str) -> Result<bool, String> {
    array
        .as_any()
        .downcast_ref::<BooleanArray>()
        .map(|values| values.value(row))
        .ok_or_else(|| format!("{name} is not Arrow bool"))
}

pub(crate) fn field_index(spec: &TableSpec, name: &str) -> Result<usize, String> {
    spec.ordered_fields
        .iter()
        .position(|field| field.name == name)
        .ok_or_else(|| format!("{}.{} field is missing", spec.table_id, name))
}
