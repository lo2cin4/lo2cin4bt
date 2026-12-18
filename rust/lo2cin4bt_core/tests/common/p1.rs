use arrow_array::{
    ArrayRef, Float64Array, Int32Array, RecordBatch, StringArray, TimestampMicrosecondArray,
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use serde_json::{json, Value};
use std::{fs, path::Path, process::Command, sync::Arc};

pub(super) const DAY: i64 = 86_400_000_000_000;

pub(super) fn snapshot(path: &Path, period: ArrayRef) {
    snapshot_with_tail(path, period, 4.);
}

pub(super) fn snapshot_with_tail(path: &Path, period: ArrayRef, tail: f64) {
    let times = |values: Vec<Option<i64>>| {
        Arc::new(TimestampMicrosecondArray::from(values).with_timezone("UTC"))
    };
    let import = 100 * DAY / 1000;
    let cols: Vec<(&str, ArrayRef)> = vec![
        ("series", Arc::new(StringArray::from(vec!["rate"; 5]))),
        ("period", period),
        ("tentative", Arc::new(Int32Array::from(vec![0, 1, 0, 0, 0]))),
        ("revision", Arc::new(Int32Array::from(vec![1, 2, 1, 1, 1]))),
        (
            "value_numeric",
            Arc::new(Float64Array::from(vec![2., 99., tail, 6., 8.])),
        ),
        ("value", Arc::new(StringArray::from(vec!["ignored"; 5]))),
        (
            "released_at",
            times(vec![None, None, None, Some(4 * DAY / 1000), None]),
        ),
        ("first_seen_at", times(vec![Some(import); 5])),
        ("available_at", times(vec![Some(import); 5])),
        (
            "ingest_mode",
            Arc::new(StringArray::from(vec![
                "backfill", "backfill", "backfill", "backfill", "live",
            ])),
        ),
    ];
    let batch = RecordBatch::try_from_iter(cols).unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .build();
    let mut writer =
        ArrowWriter::try_new(fs::File::create(path).unwrap(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
}

pub(super) fn spec(file: &str) -> Value {
    json!({
        "source_path": file,
        "backfill_lag_days": 1,
        "pit_policy": {"rate":{"ffill_limit":10,"allow_zero_streak":true,"breakpoints":[]}},
        "decisions": [2 * DAY - 2, 2 * DAY - 1, 3 * DAY - 1, 6 * DAY],
        "factor": {
            "factor_id":"scaled_rate", "version":"1", "clock":"UTC", "unit":"points",
            "inputs":{"x":{"series_id":"rate"}},
            "expression_or_template":{"template":"formula","expression":"x * 2"},
            "stationarity_params":{}
        }
    })
}

pub(super) fn seal(root: &Path, spec: &Value, target: &str) -> std::process::Output {
    let path = root.join("spec.json");
    fs::write(&path, serde_json::to_vec(spec).unwrap()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_engine_service_cli"))
        .arg("seal-factor")
        .arg(path)
        .arg(root.join(target))
        .output()
        .unwrap()
}
