use arrow_array::{ArrayRef, RecordBatch, StringArray, TimestampNanosecondArray};
use chrono::DateTime;
use lo2cin4bt_core::market_data_kernel::{
    replay_market_data_bundle_v3, seal_market_data_bundle_v3, AvailabilityIdentity,
    ExternalFeatureSourceIdentity, MarketDataBundleV3, MarketDataBundleV3ReplayInput,
    MarketDataBundleV3SealInput, ReferenceSource,
};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use std::fs::File;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tempfile::TempDir;

const MANIFEST_FIXTURE: &str = include_str!(
    "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
);

fn fixture_tables() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/v230/cross-market-replay-v1/tables")
}

fn raw_ingress() -> TempDir {
    let ingress = tempfile::tempdir().expect("raw ingress tempdir");
    let target = ingress.path().join("tables");
    std::fs::create_dir(&target).expect("raw ingress tables");
    for name in [
        "execution_rows.parquet",
        "reference_market_direction.parquet",
        "session_windows_xnys.parquet",
        "session_windows_xkrx.parquet",
    ] {
        std::fs::copy(fixture_tables().join(name), target.join(name))
            .expect("copy raw ingress table");
    }
    assert!(
        !target.join("eligibility_mapping.parquet").exists(),
        "the Rust seal test must not receive a precomputed mapping"
    );
    ingress
}

fn rewrite_reference_as_intraday_same_symbol(ingress: &TempDir) {
    let source = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let staged = ingress
        .path()
        .join("tables/reference_market_direction.intraday.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&source).expect("intraday reference source"),
    )
    .expect("intraday reference reader");
    let schema = builder.schema().clone();
    let reader = builder.build().expect("intraday reference batches");
    let opens = [
        "2024-03-08T00:00:00Z",
        "2024-03-11T00:00:00Z",
        "2024-07-03T00:00:00Z",
        "2024-07-04T00:00:00Z",
        "2024-07-05T00:00:00Z",
    ];
    let event_ns = opens
        .iter()
        .map(|value| {
            DateTime::parse_from_rfc3339(value)
                .expect("intraday open timestamp")
                .timestamp_nanos_opt()
                .expect("intraday open nanoseconds")
                + 60_000_000_000
        })
        .collect::<Vec<_>>();
    let available_ns = event_ns
        .iter()
        .map(|value| value + 1_000_000_000)
        .collect::<Vec<_>>();
    let mut writer = ArrowWriter::try_new(
        File::create(&staged).expect("intraday reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("intraday reference writer");
    for batch in reader {
        let batch = batch.expect("intraday reference batch");
        let mut columns = batch.columns().to_vec();
        columns[1] = Arc::new(StringArray::from_iter_values(
            (0..batch.num_rows()).map(|_| "SNDK"),
        )) as ArrayRef;
        columns[3] = Arc::new(
            TimestampNanosecondArray::from_iter_values(event_ns.iter().copied())
                .with_timezone("UTC"),
        ) as ArrayRef;
        columns[4] = Arc::new(
            TimestampNanosecondArray::from_iter_values(available_ns.iter().copied())
                .with_timezone("UTC"),
        ) as ArrayRef;
        writer
            .write(&RecordBatch::try_new(Arc::clone(&schema), columns).expect("intraday batch"))
            .expect("write intraday reference batch");
    }
    writer.close().expect("close intraday reference writer");
    std::fs::remove_file(&source).expect("remove original reference fixture");
    std::fs::rename(staged, source).expect("publish intraday reference fixture");
}

fn draft_manifest() -> MarketDataBundleV3 {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(MANIFEST_FIXTURE).expect("v3 draft manifest");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("eligibility declaration")
        .row_count = 0;
    manifest
}

fn set_max_age(identity: &mut AvailabilityIdentity, value: &str) {
    match identity {
        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ProviderBarClosePlusAssumedLag { max_age, .. }
        | AvailabilityIdentity::ExplicitColumn { max_age, .. } => {
            *max_age = value.to_string();
        }
    }
}

fn add_second_raw_reference(ingress: &TempDir, manifest: &mut MarketDataBundleV3) {
    let source_path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let target_path = ingress
        .path()
        .join("tables/reference_market_direction_alt.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(source_path).expect("first reference source"),
    )
    .expect("first reference reader");
    let schema = builder.schema().clone();
    let reader = builder.build().expect("first reference batches");
    let mut writer = ArrowWriter::try_new(
        File::create(target_path).expect("second reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("second reference writer");
    for batch in reader {
        let batch = batch.expect("first reference batch");
        let mut columns = batch.columns().to_vec();
        columns[0] = Arc::new(StringArray::from_iter_values(
            (0..batch.num_rows()).map(|_| "reference_market_direction_alt"),
        )) as ArrayRef;
        writer
            .write(&RecordBatch::try_new(Arc::clone(&schema), columns).expect("second batch"))
            .expect("write second reference");
    }
    writer.close().expect("close second reference");

    let mut stream = manifest.reference_streams[0].clone();
    stream.feature_id = "reference_market_direction_alt".to_string();
    stream.feature_identity.feature_id = stream.feature_id.clone();
    stream.table = stream.feature_id.clone();
    manifest.reference_streams.push(stream);
    let mut table = manifest.tables.reference_rows["reference_market_direction"].clone();
    table.table_id = "reference_rows.reference_market_direction_alt".to_string();
    table.path = "tables/reference_market_direction_alt.parquet".to_string();
    manifest
        .tables
        .reference_rows
        .insert("reference_market_direction_alt".to_string(), table);
    let lineage = manifest.lineage.references["reference_market_direction"].clone();
    manifest
        .lineage
        .references
        .insert("reference_market_direction_alt".to_string(), lineage);
    let mut source_units =
        manifest.lineage.source_units["reference_rows.reference_market_direction"].clone();
    source_units[0].unit_id = "fixture-reference-market-direction-alt".to_string();
    manifest.lineage.source_units.insert(
        "reference_rows.reference_market_direction_alt".to_string(),
        source_units,
    );
}

#[test]
fn atomic_seal_derives_reference_eligibility_from_raw_tables_in_bounded_batches() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("seal output tempdir");

    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: draft_manifest(),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("Rust atomic seal must derive eligibility");

    assert_eq!(report.status, "pass");
    assert!(report.peak_batch_rows <= 2);
    assert_eq!(
        report.content_hash,
        "aef673a318fabfec51c68257d4daee368a491d4c830c834a004d4994fa700047"
    );
    let bundle_root = PathBuf::from(&report.bundle_root);
    let manifest: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    let mapping = manifest
        .tables
        .eligibility_mapping
        .as_ref()
        .expect("derived mapping table");
    assert_eq!(mapping.row_count, 5);
    assert_eq!(
        mapping.logical_rows_hash,
        "8e54e56a130e83f60b6e3d3a0732953315b8a25575943513bbe6533a6be5e581"
    );
    assert!(bundle_root.join(&mapping.path).is_file());
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest,
        bundle_root: bundle_root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("derived bundle replay");
    assert_eq!(replay.status, "pass");
    assert!(replay.peak_batch_rows <= 2);
}

#[test]
fn atomic_seal_accepts_intraday_provider_reference_for_same_symbol() {
    let ingress = raw_ingress();
    rewrite_reference_as_intraday_same_symbol(&ingress);
    let output = tempfile::tempdir().expect("intraday seal output");
    let mut manifest = draft_manifest();
    let stream = &mut manifest.reference_streams[0];
    stream.source = ReferenceSource::ProviderBars {
        provider_id: "yfinance".to_string(),
        symbol: "SNDK".to_string(),
    };
    if let ExternalFeatureSourceIdentity::ProviderBars { symbol, .. } =
        &mut stream.feature_identity.source
    {
        *symbol = "SNDK".to_string();
    } else {
        panic!("fixture reference must use provider bars");
    }
    stream.bar_spec.unit = "minute".to_string();
    stream.feature_identity.bar_spec = stream.bar_spec.clone();
    stream.availability_identity = AvailabilityIdentity::ProviderBarClosePlusAssumedLag {
        lag: "PT1S".to_string(),
        lag_semantics: "fixture_assumption_not_historical_provider_fact".to_string(),
        identity_component: "benchmark_bar_close".to_string(),
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        max_age: "PT1M".to_string(),
    };
    stream.feature_identity.availability = stream.availability_identity.clone();
    manifest
        .lineage
        .references
        .get_mut("reference_market_direction")
        .expect("reference lineage")
        .availability_model =
        "provider_bar_close_plus_assumed_lag:PT1S:benchmark_bar_close".to_string();

    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("intraday same-symbol provider reference must seal");

    assert_eq!(report.status, "pass");
}

#[test]
fn atomic_seal_rejects_intraday_rows_disguised_as_session_close() {
    let ingress = raw_ingress();
    rewrite_reference_as_intraday_same_symbol(&ingress);
    let output = tempfile::tempdir().expect("intraday session-close output");
    let mut manifest = draft_manifest();
    let stream = &mut manifest.reference_streams[0];
    stream.source = ReferenceSource::ProviderBars {
        provider_id: "yfinance".to_string(),
        symbol: "SNDK".to_string(),
    };
    if let ExternalFeatureSourceIdentity::ProviderBars { symbol, .. } =
        &mut stream.feature_identity.source
    {
        *symbol = "SNDK".to_string();
    } else {
        panic!("fixture reference must use provider bars");
    }
    stream.bar_spec.unit = "minute".to_string();
    stream.feature_identity.bar_spec = stream.bar_spec.clone();

    let error = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect_err("session-close identity must reject intraday rows");

    assert!(
        error.contains("session-close availability cannot label minute or hour bars")
            || error.contains("session/availability evidence is invalid")
    );
}

#[test]
fn invalid_reference_evidence_publishes_no_bundle() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("seal output tempdir");
    let mut manifest = draft_manifest();
    manifest.reference_streams[0].source = serde_json::from_value(serde_json::json!({
        "kind": "provider_bars",
        "provider_id": "yfinance",
        "symbol": "^WRONG"
    }))
    .expect("tampered reference identity");
    match &mut manifest.reference_streams[0].feature_identity.source {
        ExternalFeatureSourceIdentity::ProviderBars { symbol, .. } => {
            *symbol = "^WRONG".to_string();
        }
        ExternalFeatureSourceIdentity::LocalFile { .. } => {
            panic!("fixture reference must use provider bars");
        }
    }

    let error = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect_err("reference identity mismatch must fail");

    assert!(error.contains("session/availability evidence is invalid"));
    let published_directories = std::fs::read_dir(output.path())
        .expect("output entries")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_dir()))
        .count();
    assert_eq!(published_directories, 0);
}

#[test]
fn complete_reference_identity_changes_seal_hash_and_tamper_fails_replay() {
    let ingress = raw_ingress();
    let output_original = tempfile::tempdir().expect("original seal output");
    let original = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: draft_manifest(),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output_original.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("original reference identity must seal");

    let output_changed = tempfile::tempdir().expect("changed seal output");
    let mut changed = draft_manifest();
    set_max_age(
        &mut changed.reference_streams[0].availability_identity,
        "PT1H",
    );
    set_max_age(
        &mut changed.reference_streams[0].feature_identity.availability,
        "PT1H",
    );
    let changed_report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: changed,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output_changed.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("changed max_age identity must seal independently");
    assert_ne!(original.content_hash, changed_report.content_hash);

    let mut tampered: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(Path::new(&original.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    set_max_age(
        &mut tampered.reference_streams[0].availability_identity,
        "PT1H",
    );
    set_max_age(
        &mut tampered.reference_streams[0].feature_identity.availability,
        "PT1H",
    );
    let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest: tampered,
        bundle_root: original.bundle_root,
        batch_rows: 2,
    })
    .expect_err("identity tamper without resealing must fail replay");
    assert!(
        error.contains("eligibility mapping mismatch"),
        "unexpected tamper rejection: {error}"
    );
}

#[test]
fn reference_identity_is_required_and_denies_unknown_fields() {
    let mut missing: serde_json::Value =
        serde_json::from_str(MANIFEST_FIXTURE).expect("manifest value");
    missing["reference_streams"][0]
        .as_object_mut()
        .expect("reference object")
        .remove("feature_identity");
    assert!(serde_json::from_value::<MarketDataBundleV3>(missing).is_err());

    let mut unknown: serde_json::Value =
        serde_json::from_str(MANIFEST_FIXTURE).expect("manifest value");
    unknown["reference_streams"][0]["feature_identity"]["alignment"]
        .as_object_mut()
        .expect("alignment object")
        .insert("unknown".to_string(), serde_json::json!(true));
    assert!(serde_json::from_value::<MarketDataBundleV3>(unknown).is_err());
}

#[test]
fn formal_local_file_source_identity_survives_the_same_atomic_seal() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("local source seal output");
    let mut manifest = draft_manifest();
    let stream = &mut manifest.reference_streams[0];
    stream.source = ReferenceSource::LocalFile {
        path: "reference_market_direction.csv".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
        path: "reference_market_direction.csv".to_string(),
        event_time_column: "event_timestamp".to_string(),
        available_time_column: "available_timestamp".to_string(),
    };
    stream.availability_identity = AvailabilityIdentity::ExplicitColumn {
        lag: "PT0S".to_string(),
        lag_semantics: "not_applicable_explicit_column".to_string(),
        identity_component: "explicit_available_time".to_string(),
        event_time_field: "event_timestamp".to_string(),
        available_time_field: "available_timestamp".to_string(),
        max_age: "P1D".to_string(),
    };
    stream.feature_identity.availability = stream.availability_identity.clone();
    stream.connector_id = "csv_rust_v1".to_string();
    let lineage = manifest
        .lineage
        .references
        .get_mut("reference_market_direction")
        .expect("reference lineage");
    lineage.connector_id = "csv_rust_v1".to_string();
    lineage.availability_model = "explicit_column:PT0S:explicit_available_time".to_string();

    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("local source identity must use the same atomic seal");
    assert_eq!(report.status, "pass");
}

#[test]
fn atomic_seal_supports_multiple_reference_features_without_order_reset() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("seal output tempdir");
    let mut manifest = draft_manifest();
    add_second_raw_reference(&ingress, &mut manifest);

    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("two references must share one deterministic mapping");

    let sealed: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(Path::new(&report.bundle_root).join("manifest.json"))
            .expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    assert_eq!(
        sealed
            .tables
            .eligibility_mapping
            .expect("derived mapping")
            .row_count,
        10
    );
    assert!(report.peak_batch_rows <= 2);
}
