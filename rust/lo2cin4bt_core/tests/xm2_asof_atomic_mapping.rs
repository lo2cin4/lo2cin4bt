use arrow_array::{Array, ArrayRef, BooleanArray, RecordBatch, StringArray, TimestampNanosecondArray};
use lo2cin4bt_core::engine_request::ExternalFeatureAlignmentPolicyV1;
use lo2cin4bt_core::market_data_kernel::{
    replay_market_data_bundle_v3, seal_market_data_bundle_v3, MarketDataBundleV3, TableSpec,
    MarketDataBundleV3ReplayInput, MarketDataBundleV3SealInput,
};
use std::path::{Path, PathBuf};
use std::fs::File;
use std::sync::Arc;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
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
    assert!(!target.join("eligibility_mapping.parquet").exists());
    ingress
}

fn asof_manifest() -> MarketDataBundleV3 {
    let mut manifest: MarketDataBundleV3 =
        serde_json::from_str(MANIFEST_FIXTURE).expect("v3 draft manifest");
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("eligibility declaration")
        .row_count = 0;
    manifest.mapping_derivation_policy.policy_id =
        "cross_market_session_eligibility.v2".to_string();
    manifest.mapping_derivation_policy.session_relation =
        "latest_available_at_destination_cutoff".to_string();
    for stream in &mut manifest.reference_streams {
        stream.feature_identity.alignment.policy_version =
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
        stream.feature_identity.alignment.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        stream.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
    }
    if let Some(units) = manifest
        .lineage
        .source_units
        .get_mut("eligibility_mapping")
    {
        units[0].unit_id = "cross_market_session_eligibility.v2".to_string();
    }
    manifest
}

fn add_second_raw_reference(ingress: &TempDir, manifest: &mut MarketDataBundleV3) {
    let source_path = ingress
        .path()
        .join("tables/reference_market_direction.parquet");
    let target_path = ingress
        .path()
        .join("tables/reference_market_direction_alt.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&source_path).expect("second reference source"),
    )
    .expect("second reference reader");
    let schema = builder.schema().clone();
    let reader = builder.build().expect("second reference batches");
    let mut writer = ArrowWriter::try_new(
        File::create(&target_path).expect("second reference target"),
        Arc::clone(&schema),
        None,
    )
    .expect("second reference writer");
    for batch in reader {
        let batch = batch.expect("second reference batch");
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
    stream.feature_identity.alignment.policy_version =
        ExternalFeatureAlignmentPolicyV1::LegacyStrict;
    stream.feature_identity.alignment.session_relation =
        "same_official_session_label".to_string();
    stream.feature_identity.alignment.carry_policy = "forbidden".to_string();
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
    let mut units = manifest.lineage.source_units["reference_rows.reference_market_direction"].clone();
    units[0].unit_id = "fixture-reference-market-direction-alt".to_string();
    manifest.lineage.source_units.insert(
        "reference_rows.reference_market_direction_alt".to_string(),
        units,
    );
}

fn sealed_mapping_rows(bundle_root: &Path) -> Vec<(String, String, String, bool)> {
    let path = bundle_root.join("tables/eligibility_mapping.parquet");
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(path).expect("sealed mapping table"),
    )
    .expect("sealed mapping reader");
    let reader = builder.build().expect("sealed mapping batches");
    let mut rows = Vec::new();
    for batch in reader {
        let batch = batch.expect("sealed mapping batch");
        let source_ids = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("mapping source ids");
        let source_sessions = batch
            .column(2)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("mapping source sessions");
        let destinations = batch
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("mapping destinations");
        let eligible = batch
            .column(8)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .expect("mapping eligible");
        for row in 0..batch.num_rows() {
            rows.push((
                source_ids.value(row).to_string(),
                source_sessions.value(row).to_string(),
                destinations.value(row).to_string(),
                eligible.value(row),
            ));
        }
    }
    rows
}

const LOGICAL_ROW_DOMAIN: &[u8] = b"lo2cin4bt.arrow-logical-row-sha256.v1\0";

#[derive(Clone, Copy, Debug)]
enum SemanticMappingMutation {
    Missing,
    DuplicateDestination,
    OrphanDestination,
    WrongSourceSession,
}

fn flattened_tables(manifest: &MarketDataBundleV3) -> Vec<&TableSpec> {
    let mut tables = vec![&manifest.tables.execution_rows];
    tables.extend(manifest.tables.reference_rows.values());
    tables.extend(manifest.tables.session_windows.values());
    if let Some(table) = &manifest.tables.eligibility_mapping {
        tables.push(table);
    }
    tables.sort_by(|left, right| left.table_id.cmp(&right.table_id));
    tables
}

fn hash_length_prefixed(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn logical_mapping_hash(spec: &TableSpec, batches: &[RecordBatch]) -> String {
    assert_eq!(
        batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
        spec.row_count
    );
    let mut hasher = Sha256::new();
    hasher.update(LOGICAL_ROW_DOMAIN);
    hasher.update((spec.ordered_fields.len() as u32).to_be_bytes());
    for field in &spec.ordered_fields {
        for value in [&field.name, &field.arrow_type, &field.semantic_role] {
            hash_length_prefixed(&mut hasher, value.as_bytes());
        }
        hasher.update([u8::from(field.nullable)]);
    }
    hasher.update((spec.row_count as u64).to_be_bytes());
    for batch in batches {
        for row in 0..batch.num_rows() {
            for (index, field) in spec.ordered_fields.iter().enumerate() {
                let array = batch.column(index);
                if array.is_null(row) {
                    assert!(field.nullable);
                    hasher.update([0]);
                    continue;
                }
                hasher.update([1]);
                match field.arrow_type.as_str() {
                    "utf8" => hash_length_prefixed(
                        &mut hasher,
                        array
                            .as_any()
                            .downcast_ref::<StringArray>()
                            .expect("mapping utf8 field")
                            .value(row)
                            .as_bytes(),
                    ),
                    "timestamp_ns_utc" => hasher.update(
                        array
                            .as_any()
                            .downcast_ref::<TimestampNanosecondArray>()
                            .expect("mapping timestamp field")
                            .value(row)
                            .to_be_bytes(),
                    ),
                    "bool" => hasher.update([u8::from(
                        array
                            .as_any()
                            .downcast_ref::<BooleanArray>()
                            .expect("mapping bool field")
                            .value(row),
                    )]),
                    other => panic!("unexpected mapping field type {other}"),
                }
            }
        }
    }
    format!("{:x}", hasher.finalize())
}

fn recompute_seal_hash(manifest: &MarketDataBundleV3) -> String {
    let mut references = manifest.reference_streams.clone();
    references.sort_by(|left, right| left.feature_id.cmp(&right.feature_id));
    let calendars: Vec<Value> = manifest
        .calendars
        .iter()
        .map(|(key, value)| {
            json!({
                "calendar_key": key,
                "calendar_id": value.calendar_id,
                "timezone": value.timezone,
                "rules_version": value.rules_version,
                "logical_rows_hash": value.logical_rows_hash,
                "session_window_table": value.session_window_table,
            })
        })
        .collect();
    let lineage_references: Vec<Value> = manifest
        .lineage
        .references
        .iter()
        .map(|(feature_id, value)| {
            json!({
                "feature_id": feature_id,
                "source_hash": value.source_hash,
                "connector_id": value.connector_id,
                "availability_model": value.availability_model,
            })
        })
        .collect();
    let lineage_source_units: Vec<Value> = manifest
        .lineage
        .source_units
        .iter()
        .map(|(table_id, units)| json!({"table_id": table_id, "units": units}))
        .collect();
    let table_identities: Vec<Value> = flattened_tables(manifest)
        .into_iter()
        .map(|table| {
            json!({
                "table_id": table.table_id,
                "role": table.role,
                "transport": table.transport,
                "row_count": table.row_count,
                "ordered_fields": table.ordered_fields,
                "logical_rows_hash_algorithm": table.logical_rows_hash_algorithm,
                "logical_rows_hash": table.logical_rows_hash,
            })
        })
        .collect();
    let descriptor = json!({
        "descriptor_version": manifest.seal.descriptor_version,
        "schema_identity": {
            "schema_version": manifest.schema_version,
            "contract_id": manifest.contract_id,
            "ingress_contract": manifest.ingress_contract,
        },
        "quality_policy": manifest.quality,
        "aggregation_policy": manifest.aggregation_policy,
        "execution_stream": manifest.execution_stream,
        "reference_streams": references,
        "calendars": calendars,
        "finalized_lineage": {
            "finalized": manifest.lineage.finalized,
            "execution": manifest.lineage.execution,
            "references": lineage_references,
            "source_units": lineage_source_units,
        },
        "mapping_derivation_policy": manifest.mapping_derivation_policy,
        "table_identities": table_identities,
        "compatibility_policy": manifest.compatibility_policy,
    });
    format!(
        "{:x}",
        Sha256::digest(serde_jcs::to_vec(&descriptor).expect("seal descriptor JCS"))
    )
}

fn rewrite_mapping_semantically(
    manifest: &mut MarketDataBundleV3,
    root: &Path,
    mutation: SemanticMappingMutation,
) -> String {
    let spec = manifest
        .tables
        .eligibility_mapping
        .as_ref()
        .expect("mapping spec");
    let path = root.join(&spec.path);
    let builder = ParquetRecordBatchReaderBuilder::try_new(
        File::open(&path).expect("mapping source"),
    )
    .expect("mapping reader");
    let schema = builder.schema().clone();
    let batch = builder
        .build()
        .expect("mapping batches")
        .next()
        .expect("mapping batch")
        .expect("mapping batch valid");
    assert_eq!(batch.num_rows(), 4);
    let mut columns = batch.columns().to_vec();
    match mutation {
        SemanticMappingMutation::Missing => {
            manifest
                .tables
                .eligibility_mapping
                .as_mut()
                .expect("mapping spec")
                .row_count = 3;
        }
        SemanticMappingMutation::DuplicateDestination => {
            let index = schema.index_of("destination_session_label").expect("destination");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("destination strings");
            columns[index] = Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|row| if row == 1 { values.value(0) } else { values.value(row) }),
            )) as ArrayRef;
        }
        SemanticMappingMutation::OrphanDestination => {
            let index = schema.index_of("destination_session_label").expect("destination");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("destination strings");
            columns[index] = Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|row| if row == 3 { "2024-07-08" } else { values.value(row) }),
            )) as ArrayRef;
        }
        SemanticMappingMutation::WrongSourceSession => {
            let index = schema.index_of("source_session_label").expect("source session");
            let values = batch
                .column(index)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("source session strings");
            columns[index] = Arc::new(StringArray::from_iter_values(
                (0..batch.num_rows()).map(|row| if row == 0 { "2024-03-11" } else { values.value(row) }),
            )) as ArrayRef;
        }
    }
    let output = if matches!(mutation, SemanticMappingMutation::Missing) {
        RecordBatch::try_new(Arc::clone(&schema), columns)
            .expect("mapping mutation batch")
            .slice(0, 3)
    } else {
        RecordBatch::try_new(Arc::clone(&schema), columns).expect("mapping mutation batch")
    };
    let mut writer = ArrowWriter::try_new(
        File::create(&path).expect("mapping target"),
        Arc::clone(&schema),
        None,
    )
    .expect("mapping writer");
    writer.write(&output).expect("mapping mutation write");
    writer.close().expect("mapping mutation close");
    logical_mapping_hash(
        manifest
            .tables
            .eligibility_mapping
            .as_ref()
            .expect("mapping spec"),
        &[output],
    )
}

fn reseal_mapping_identity(manifest: &mut MarketDataBundleV3, mapping_hash: String) {
    manifest
        .tables
        .eligibility_mapping
        .as_mut()
        .expect("mapping spec")
        .logical_rows_hash = mapping_hash.clone();
    for unit in manifest
        .lineage
        .source_units
        .get_mut("eligibility_mapping")
        .expect("mapping lineage")
    {
        unit.logical_rows_hash = mapping_hash.clone();
    }
    let seal_hash = recompute_seal_hash(manifest);
    manifest.seal.content_hash = seal_hash.clone();
    manifest.bundle_id = format!("mdbv3-sha256-{seal_hash}");
}

#[test]
fn xm2a_atomic_seal_derives_destination_indexed_asof_mapping_from_raw_rows() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("seal output tempdir");
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: asof_manifest(),
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("asof atomic seal should derive mapping from raw evidence");
    assert_eq!(report.status, "pass");
    assert!(report.row_count > 0);
    let bundle_root = PathBuf::from(&report.bundle_root);
    let sealed: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(bundle_root.join("manifest.json")).expect("sealed manifest bytes"),
    )
    .expect("sealed manifest");
    assert_eq!(
        sealed
            .tables
            .eligibility_mapping
            .as_ref()
            .expect("derived mapping")
            .row_count,
        4
    );
    assert_eq!(
        sealed_mapping_rows(&bundle_root),
        vec![
            (
                "ks11-20240308".to_string(),
                "2024-03-08".to_string(),
                "2024-03-08".to_string(),
                true,
            ),
            (
                "ks11-20240311".to_string(),
                "2024-03-11".to_string(),
                "2024-03-11".to_string(),
                true,
            ),
            (
                "ks11-20240703".to_string(),
                "2024-07-03".to_string(),
                "2024-07-03".to_string(),
                true,
            ),
            (
                "ks11-20240705".to_string(),
                "2024-07-05".to_string(),
                "2024-07-05".to_string(),
                true,
            ),
        ]
    );
    let replay = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
        manifest: sealed,
        bundle_root: bundle_root.to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("independent replay must recompute asof mapping");
    assert_eq!(replay.status, "pass");
}

#[test]
fn xm2a_v1_mapping_policy_rejects_asof_feature_alignment() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("mismatched policy output");
    let mut manifest = asof_manifest();
    manifest.mapping_derivation_policy.policy_id =
        "cross_market_session_eligibility.v1".to_string();
    manifest.mapping_derivation_policy.session_relation =
        "same_official_session_label".to_string();
    manifest
        .lineage
        .source_units
        .get_mut("eligibility_mapping")
        .expect("mapping source unit")[0]
        .unit_id = "cross_market_session_eligibility.v1".to_string();
    let error = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect_err("v1 mapping must not dispatch an asof feature");
    assert!(error.contains("does not match feature alignment policy"));
}

#[test]
fn xm2a_independent_replay_rejects_rehashed_semantic_mapping_tamper() {
    for mutation in [
        SemanticMappingMutation::Missing,
        SemanticMappingMutation::DuplicateDestination,
        SemanticMappingMutation::OrphanDestination,
        SemanticMappingMutation::WrongSourceSession,
    ] {
        let ingress = raw_ingress();
        let output = tempfile::tempdir().expect("semantic tamper output");
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: asof_manifest(),
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 8,
        })
        .expect("semantic tamper source seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let mut sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("semantic tamper sealed manifest"),
        )
        .expect("semantic tamper manifest JSON");
        assert_eq!(
            recompute_seal_hash(&sealed),
            sealed.seal.content_hash,
            "semantic tamper helper must match the production seal hash before mutation"
        );
        let mapping_hash = rewrite_mapping_semantically(&mut sealed, &bundle_root, mutation);
        reseal_mapping_identity(&mut sealed, mapping_hash);
        let error = replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
            manifest: sealed,
            bundle_root: bundle_root.to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect_err("independent replay must reject semantic mapping tamper after rehash");
        assert!(!error.contains("canonical logical_rows_hash mismatch"));
        match mutation {
            SemanticMappingMutation::Missing | SemanticMappingMutation::WrongSourceSession => {
                assert!(
                    error.contains("eligibility mapping mismatch"),
                    "{mutation:?} must fail recomputed mapping semantics, got: {error}"
                );
            }
            SemanticMappingMutation::DuplicateDestination => {
                assert!(
                    error.contains("duplicate eligibility evidence"),
                    "duplicate destination must fail evidence uniqueness, got: {error}"
                );
            }
            SemanticMappingMutation::OrphanDestination => {
                assert!(
                    error.contains("eligibility mapping mismatch"),
                    "orphan destination must fail expected-set semantics, got: {error}"
                );
            }
        }
    }
}

#[test]
fn xm2a_v2_mapping_policy_accepts_mixed_strict_and_asof_features() {
    let ingress = raw_ingress();
    let output = tempfile::tempdir().expect("mixed policy output");
    let mut manifest = asof_manifest();
    add_second_raw_reference(&ingress, &mut manifest);
    let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
        draft_manifest: manifest,
        ingress_root: ingress.path().to_string_lossy().into_owned(),
        output_root: output.path().to_string_lossy().into_owned(),
        batch_rows: 2,
    })
    .expect("v2 mapping must support mixed strict and asof features");
    assert_eq!(report.status, "pass");
    let sealed: MarketDataBundleV3 = serde_json::from_slice(
        &std::fs::read(Path::new(&report.bundle_root).join("manifest.json"))
            .expect("mixed sealed manifest bytes"),
    )
    .expect("mixed sealed manifest");
    assert_eq!(
        sealed
            .tables
            .eligibility_mapping
            .as_ref()
            .expect("mixed derived mapping")
            .row_count,
        9
    );
}
