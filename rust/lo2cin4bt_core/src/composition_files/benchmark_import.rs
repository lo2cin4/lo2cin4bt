//! Canonical CSV ingress and row identity verification for certified imports.

use std::collections::HashSet;
use std::fs::File;

use arrow_array::StringArray;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::Deserialize;
use serde_json::{json, Value};

use crate::csv_market_data_ingress::{run_csv_market_data_ingress, CsvMarketDataIngressInput};
use crate::market_data_kernel::{validate_reference_ingress_artifact, ReferenceIngressValidationInput};

const MAX_ROWS: usize = 4096;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    ingress: CsvMarketDataIngressInput,
    row_ids: HashSet<String>,
}

pub(crate) fn run(payload: Value) -> Result<Value, String> {
    let Request { ingress, row_ids } =
        serde_json::from_value(payload).map_err(|error| error.to_string())?;
    let reference = ingress.reference.as_ref().ok_or("missing CSV reference")?;
    let mut validation: ReferenceIngressValidationInput = serde_json::from_value(json!({
        "schema_version":"reference_ingress_validation_request.v1",
        "connector_id":"csv_rust_v1",
        "expected_stream_role":"reference",
        "expected_feature_id":reference.feature_id,
        "expected_source_path":ingress.source_path,
        "expected_source_calendar_id":reference.source_calendar_id,
        "expected_timezone":reference.timezone,
        "expected_columns":reference.columns,
        "expected_availability_identity":reference.availability_identity,
        "result":null,
        "batch_rows":MAX_ROWS,
    }))
    .map_err(|error| error.to_string())?;
    let result = run_csv_market_data_ingress(ingress).map_err(|error| error.to_string())?;
    let path = result.ingress_path.clone();
    validation.result = serde_json::to_value(result).map_err(|error| error.to_string())?;
    let verified = validate_reference_ingress_artifact(validation.clone())?;
    // The import directory owns both files. Preserve the verified hashes.
    validation.result["ingress_path"] = json!("canonical.parquet");
    validation.result["reference_metadata"]["source"]["path"] = json!("source.csv");
    let receipt = json!({"result":validation.result,"validation":verified});
    let file = File::open(path).map_err(|error| error.to_string())?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(|error| error.to_string())?;
    let count = reader.metadata().file_metadata().num_rows();
    if !(1..=MAX_ROWS as i64).contains(&count) {
        return Ok(json!({"invalid":"row_budget","receipt":receipt}));
    }
    let mut observed = HashSet::new();
    for batch in reader.build().map_err(|error| error.to_string())? {
        let batch = batch.map_err(|error| error.to_string())?;
        let column = batch.column_by_name("source_row_id")
            .and_then(|column| column.as_any().downcast_ref::<StringArray>())
            .ok_or("missing canonical source row IDs")?;
        for value in column.iter() {
            if !value.is_some_and(|value| observed.insert(value.to_owned())) {
                return Ok(json!({"invalid":"row_ids","receipt":receipt}));
            }
        }
    }
    if observed != row_ids {
        return Ok(json!({"invalid":"row_ids","receipt":receipt}));
    }
    Ok(json!({"row_count":count,"receipt":receipt}))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ingress(rows: Value) -> (tempfile::TempDir, Value) {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.csv");
        std::fs::write(&source,
            "event_timestamp,available_timestamp,symbol,value,source_session_label,source_row_id\n2024-01-01T00:00:00Z,2024-01-01T00:00:00Z,TR,100,2024-01-01,r1\n"
        ).unwrap();
        let request = json!({"row_ids":rows,"ingress":{
            "schema_version":"csv_market_data_ingress_request.v1","connector_id":"csv_rust_v1",
            "stream_role":"reference","mode":"reference_table",
            "source_identity":{"source_id":"benchmark-test","provider_id":"csv","connector_id":"csv_rust_v1"},
            "source_path":source,"ingress_path":dir.path().join("canonical.parquet"),
            "reference":{"feature_id":"benchmark-test","source_calendar_id":"SYNTHETIC_24_7","timezone":"UTC",
                "columns":{"event_timestamp":"event_timestamp","available_timestamp":"available_timestamp","symbol":"symbol",
                    "value":"value","source_session_label":"source_session_label","source_row_id":"source_row_id"},
                "availability_identity":{"model":"explicit_column","lag":"PT0S","lag_semantics":"not_applicable_explicit_column",
                    "identity_component":"explicit_available_time","event_time_field":"event_timestamp",
                    "available_time_field":"available_timestamp","max_age":"P1D"}},
            "batch_rows":4096,"max_decoded_batch_bytes":67108864,
            "cancellation":{"token_id":"test","checkpoint":"between_batches"},
        }});
        (dir, request)
    }

    #[test]
    fn checks_canonical_parquet_and_row_evidence() {
        let (dir, request) = ingress(json!(["r1"]));
        let output = run(request).unwrap();
        let parquet = std::fs::read(dir.path().join("canonical.parquet")).unwrap();
        assert_eq!(output["row_count"], 1);
        assert_eq!(output["receipt"]["validation"]["status"], "valid");
        use sha2::{Digest, Sha256};
        assert_eq!(output["receipt"]["result"]["ingress_artifact_hash"],
            format!("{:x}", Sha256::digest(parquet)));
        let (_dir, request) = ingress(json!(["other"]));
        assert_eq!(run(request).unwrap()["invalid"], "row_ids");
    }
}
