use arrow_array::{
    ArrayRef, Date32Array, Float64Array, Int32Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use lo2cin4bt_core::{
    factor_store::{read_factor, replay_signal},
    pit_pipeline::{read_pit, read_pit_parquet, PitManifest, PitReadOptions},
};
use parquet::{arrow::ArrowWriter, basic::Compression, file::properties::WriterProperties};
use serde_json::{json, Value};
use std::{fs, path::Path, process::Command, sync::Arc};

const DAY: i64 = 86_400_000_000_000;

fn snapshot(path: &Path, period: ArrayRef) {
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
            Arc::new(Float64Array::from(vec![2., 99., 4., 6., 8.])),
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

fn spec(file: &str) -> Value {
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

fn seal(root: &Path, spec: &Value, target: &str) -> std::process::Output {
    let path = root.join("spec.json");
    fs::write(&path, serde_json::to_vec(spec).unwrap()).unwrap();
    Command::new(env!("CARGO_BIN_EXE_engine_service_cli"))
        .arg("seal-factor")
        .arg(path)
        .arg(root.join(target))
        .output()
        .unwrap()
}

#[test]
fn period_parquet_preserves_clocks_and_seals_only_explicit_unreleased_backfills() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let file = root.join("input.parquet");
    let request = spec("input.parquet");
    let decisions: Vec<i64> = serde_json::from_value(request["decisions"].clone()).unwrap();
    for (name, dates) in [
        (
            "date",
            Arc::new(Date32Array::from(vec![0, 0, 1, 2, 3])) as ArrayRef,
        ),
        (
            "text",
            Arc::new(StringArray::from(vec![
                "1970-01-01",
                "1970-01-01",
                "1970-01-02",
                "1970-01-03",
                "1970-01-04",
            ])) as ArrayRef,
        ),
    ] {
        snapshot(&file, dates);
        let strict = read_pit_parquet(&file).unwrap();
        let manifest: PitManifest = serde_json::from_value(json!({
            "schema_version":"pit_data.v1","source_sha256":strict.source_sha256(),"series":request["pit_policy"]
        })).unwrap();
        let rows = strict.series().values().next().unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].visibility(None).unwrap(), 100 * DAY);
        assert!(strict
            .align(&manifest, &decisions)
            .unwrap()
            .values()
            .flatten()
            .all(|p| p.is_missing));
        let data = read_pit(
            &file,
            PitReadOptions {
                backfill_lag_days: Some(1),
            },
        )
        .unwrap();
        let aligned = data.align(&manifest, &decisions).unwrap();
        let points = aligned.values().next().unwrap();
        assert_eq!(points[0].value, None);
        assert_eq!(points[1].visible_ts, Some(2 * DAY - 1));
        assert_eq!(points[2].visible_ts, Some(3 * DAY - 1));
        assert_eq!(points[3].value, Some(4.));
        let cli = seal(root, &request, name);
        assert!(
            cli.status.success(),
            "{}",
            String::from_utf8_lossy(&cli.stderr)
        );
        let receipt: Value = serde_json::from_slice(&cli.stdout).unwrap();
        let output = root.join(name);
        let table = read_factor(&output).unwrap();
        assert_eq!(receipt["content_hash"], table.manifest.content_hash);
        assert_eq!(table.manifest.content_hash.len(), 64);
        assert!(table.manifest.future_perturbation_verified);
        let audit = table.manifest.backfill.unwrap();
        assert_eq!((audit.backfill_lag_days, audit.backfill_lag_rows), (1, 2));
        assert_eq!(
            table.rows.iter().map(|r| r.value).collect::<Vec<_>>(),
            [None, Some(4.), Some(8.), Some(8.)]
        );
        assert_eq!(
            replay_signal(&output, &data, 6 * DAY).unwrap().value,
            Some(8.)
        );
        assert!(replay_signal(&output, &strict, 6 * DAY).is_err());
    }
}

#[test]
fn modeled_backfill_still_checks_source_visibility() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("input.csv"), concat!(
        "series,period,tentative,revision,value,released_at,first_seen_at,available_at,ingest_mode,visible_ts\n",
        "rate,1970-01-01,0,0,3.5,,1970-02-01T00:00:00Z,,backfill,1970-01-01T12:00:00Z\n"
    )).unwrap();
    let cli = seal(root, &spec("input.csv"), "store");
    assert!(!cli.status.success());
    assert!(String::from_utf8_lossy(&cli.stderr).contains("visible_ts disagrees"));
    assert!(!root.join("store").exists());
}

#[test]
fn csv_seal_checks_snapshot_and_requires_a_future_probe() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(root.join("rate.csv"), "obs_date,released_at,first_seen_at,available_at,revision_seq,is_final,value\n1970-01-01,,1970-01-01T12:00:00Z,,0,true,3.5\n").unwrap();
    let mut req = spec("rate.csv");
    req.as_object_mut().unwrap().remove("backfill_lag_days");
    let cli = seal(root, &req, "store");
    assert!(
        cli.status.success(),
        "{}",
        String::from_utf8_lossy(&cli.stderr)
    );
    let table = read_factor(&root.join("store")).unwrap();
    assert_eq!(table.rows[0].value, Some(7.));
    assert!(table.manifest.backfill.is_none());
    req["source_sha256"] = json!("0".repeat(64));
    assert!(!seal(root, &req, "wrong").status.success());
    req["source_sha256"] = json!(table.manifest.input_fingerprints.pit_data_sha256);
    req["decisions"] = json!([DAY]);
    let err = seal(root, &req, "short");
    assert!(!err.status.success());
    assert!(String::from_utf8_lossy(&err.stderr).contains("two decisions"));
    assert!(!root.join("short").exists());
}
