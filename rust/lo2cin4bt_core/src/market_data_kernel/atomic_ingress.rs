use super::*;

/// Validate the descriptor boundary without opening, copying, or decoding any
/// artifact.  The actual atomic seal remains a later phase; this preflight is
/// deliberately side-effect free and fail-closed.
pub fn validate_market_data_bundle_v3_atomic_ingress_request(
    input: &MarketDataBundleV3AtomicIngressSealRequest,
) -> Result<(), String> {
    if input.schema_version != "market_data_loader_v3_atomic_ingress_seal_request.v1" {
        return Err("unsupported atomic ingress request schema".to_string());
    }
    if input.reference_artifacts.len() > MAX_REFERENCE_STREAMS {
        return Err("atomic ingress reference artifact count exceeds limit".to_string());
    }
    if input.aggregate_metadata.max_rows == 0
        || input.aggregate_metadata.max_rows > MAX_ATOMIC_HANDOFF_ROWS
        || input.aggregate_metadata.max_encoded_bytes == 0
        || input.aggregate_metadata.max_encoded_bytes > MAX_DECODED_BATCH_BYTES
        || input.aggregate_metadata.reservation_mode != "streaming_before_materialize"
    {
        return Err("atomic ingress aggregate budget is invalid".to_string());
    }

    let mut tokens = BTreeSet::new();
    let mut rows = 0usize;
    let mut bytes = 0usize;
    validate_atomic_ingress_descriptor(
        &input.execution_artifact,
        true,
        &mut tokens,
        &mut rows,
        &mut bytes,
    )?;
    for artifact in &input.reference_artifacts {
        validate_atomic_ingress_descriptor(artifact, false, &mut tokens, &mut rows, &mut bytes)?;
    }
    if rows != input.aggregate_metadata.reserved_rows
        || bytes != input.aggregate_metadata.reserved_encoded_bytes
        || rows > input.aggregate_metadata.max_rows
        || bytes > input.aggregate_metadata.max_encoded_bytes
    {
        return Err("atomic ingress aggregate reservation does not match descriptors".to_string());
    }
    Ok(())
}

pub(super) fn validate_atomic_ingress_descriptor(
    artifact: &AtomicIngressArtifactDescriptor,
    execution: bool,
    tokens: &mut BTreeSet<String>,
    rows: &mut usize,
    bytes: &mut usize,
) -> Result<(), String> {
    let root = Path::new(&artifact.artifact_root);
    let relative = Path::new(&artifact.artifact_relative_path);
    if !root.is_absolute()
        || relative.is_absolute()
        || relative
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return Err("atomic ingress artifact path is not contained by its root".to_string());
    }
    if artifact.content_hash.len() != 64
        || !artifact
            .content_hash
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit())
    {
        return Err("atomic ingress artifact content_hash is not sha256".to_string());
    }
    if artifact.connector_id.trim().is_empty()
        || artifact.calendar_rules_version.trim().is_empty()
        || artifact.session_windows.is_empty()
    {
        return Err("atomic ingress artifact identity is incomplete".to_string());
    }
    if execution
        && artifact
            .provider_id
            .as_deref()
            .unwrap_or("")
            .trim()
            .is_empty()
    {
        return Err("execution artifact provider_id is required".to_string());
    }
    if !execution {
        let feature = artifact
            .feature_spec
            .as_ref()
            .and_then(Value::as_object)
            .ok_or_else(|| "reference artifact feature_spec is required".to_string())?;
        if feature.get("schema_version").and_then(Value::as_str) != Some("external_feature_time.v1")
        {
            return Err("reference artifact feature_spec schema is invalid".to_string());
        }
    }
    let capability = artifact
        .capability
        .as_object()
        .ok_or_else(|| "atomic ingress capability must be an object".to_string())?;
    let token = capability
        .get("ownership_token")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| "atomic ingress ownership token is required".to_string())?;
    if !tokens.insert(token.to_string()) {
        return Err("atomic ingress ownership tokens must be unique".to_string());
    }
    if capability.get("allocator_root").and_then(Value::as_str) != Some(&artifact.artifact_root)
        || capability
            .get("artifact_relative_path")
            .and_then(Value::as_str)
            != Some(&artifact.artifact_relative_path)
    {
        return Err("atomic ingress capability does not bind artifact path".to_string());
    }
    if capability.get("expected_hash").and_then(Value::as_str) != Some(&artifact.content_hash) {
        return Err("atomic ingress capability does not bind artifact hash".to_string());
    }
    if artifact.metadata_accounting.reserved_rows == 0
        || artifact.metadata_accounting.reserved_encoded_bytes == 0
        || artifact.metadata_accounting.reservation_phase != "before_python_materialization"
    {
        return Err("atomic ingress metadata reservation is invalid".to_string());
    }
    *rows = (*rows)
        .checked_add(artifact.metadata_accounting.reserved_rows)
        .ok_or_else(|| "atomic ingress row reservation overflows".to_string())?;
    *bytes = (*bytes)
        .checked_add(artifact.metadata_accounting.reserved_encoded_bytes)
        .ok_or_else(|| "atomic ingress byte reservation overflows".to_string())?;
    Ok(())
}

pub(super) fn atomic_ingress_parquet_rows(path: &Path) -> Result<usize, String> {
    let file = File::open(path).map_err(|error| format!("atomic ingress open: {error}"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| format!("atomic ingress parquet metadata: {error}"))?;
    usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "atomic ingress row_count exceeds platform limits".to_string())
}

pub(super) fn copy_atomic_ingress_artifact(
    artifact: &AtomicIngressArtifactDescriptor,
    destination: &Path,
) -> Result<usize, String> {
    let root_path = Path::new(&artifact.artifact_root);
    let root_metadata = std::fs::symlink_metadata(root_path)
        .map_err(|error| format!("atomic ingress root metadata: {error}"))?;
    if root_metadata.file_type().is_symlink() || !root_metadata.is_dir() {
        return Err("atomic ingress allocator root is not a real directory".to_string());
    }
    let root = root_path
        .canonicalize()
        .map_err(|error| format!("atomic ingress root: {error}"))?;
    let source_path = root.join(&artifact.artifact_relative_path);
    let source_metadata = std::fs::symlink_metadata(&source_path)
        .map_err(|error| format!("atomic ingress artifact metadata: {error}"))?;
    if source_metadata.file_type().is_symlink() || !source_metadata.is_file() {
        return Err("atomic ingress artifact is not a regular file".to_string());
    }
    let source = source_path
        .canonicalize()
        .map_err(|error| format!("atomic ingress artifact: {error}"))?;
    if !source.starts_with(&root) {
        return Err("atomic ingress artifact escapes allocator root".to_string());
    }
    let mut reader =
        File::open(&source).map_err(|error| format!("atomic ingress read: {error}"))?;
    let mut writer = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(|error| format!("atomic ingress staging create: {error}"))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        let count = reader
            .read(&mut buffer)
            .map_err(|error| format!("atomic ingress read: {error}"))?;
        if count == 0 {
            break;
        }
        hasher.update(&buffer[..count]);
        writer
            .write_all(&buffer[..count])
            .map_err(|error| format!("atomic ingress staging write: {error}"))?;
    }
    writer
        .sync_all()
        .map_err(|error| format!("atomic ingress staging flush: {error}"))?;
    let actual = format!("{:x}", hasher.finalize());
    if actual != artifact.content_hash {
        return Err("atomic ingress artifact hash mismatch".to_string());
    }
    atomic_ingress_parquet_rows(destination)
}

pub(super) fn atomic_window_timestamp(value: &Value, field: &str) -> Result<i64, String> {
    let raw = value
        .get(field)
        .and_then(Value::as_str)
        .ok_or_else(|| format!("atomic ingress session window {field} is required"))?;
    let parsed = DateTime::parse_from_rfc3339(raw)
        .map_err(|error| format!("atomic ingress session window {field}: {error}"))?;
    parsed
        .timestamp_nanos_opt()
        .ok_or_else(|| format!("atomic ingress session window {field} is out of range"))
}

pub(super) fn write_atomic_session_windows(
    destination: &Path,
    calendar_id: &str,
    session_kind: &str,
    windows: &[Value],
) -> Result<(), String> {
    if windows.is_empty() || windows.len() > MAX_BATCH_ROWS {
        return Err("atomic ingress session window batch is invalid".to_string());
    }
    let labels: Vec<String> = windows
        .iter()
        .map(|item| {
            item.get("session_label")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .map(str::to_string)
                .ok_or_else(|| "atomic ingress session_label is required".to_string())
        })
        .collect::<Result<_, _>>()?;
    let opens: Vec<i64> = windows
        .iter()
        .map(|item| atomic_window_timestamp(item, "open_timestamp"))
        .collect::<Result<_, _>>()?;
    let closes: Vec<i64> = windows
        .iter()
        .map(|item| atomic_window_timestamp(item, "close_timestamp"))
        .collect::<Result<_, _>>()?;
    if opens.iter().zip(&closes).any(|(open, close)| close <= open) {
        return Err("atomic ingress session window is not ordered".to_string());
    }
    let schema = Arc::new(Schema::new(vec![
        Field::new("calendar_id", DataType::Utf8, false),
        Field::new("session_label", DataType::Utf8, false),
        Field::new(
            "open_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new(
            "close_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
            false,
        ),
        Field::new("session_kind", DataType::Utf8, false),
    ]));
    let count = windows.len();
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![
            Arc::new(StringArray::from(vec![calendar_id; count])) as ArrayRef,
            Arc::new(StringArray::from(labels)) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(opens).with_timezone("UTC")) as ArrayRef,
            Arc::new(TimestampNanosecondArray::from(closes).with_timezone("UTC")) as ArrayRef,
            Arc::new(StringArray::from(vec![session_kind; count])) as ArrayRef,
        ],
    )
    .map_err(|error| format!("atomic ingress session batch: {error}"))?;
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(|error| format!("atomic ingress session staging: {error}"))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(MAX_BATCH_ROWS))
        .build();
    let mut writer = ArrowWriter::try_new(file, schema, Some(properties))
        .map_err(|error| format!("atomic ingress session writer: {error}"))?;
    writer
        .write(&batch)
        .map_err(|error| format!("atomic ingress session write: {error}"))?;
    writer
        .close()
        .map_err(|error| format!("atomic ingress session close: {error}"))?;
    Ok(())
}

pub fn seal_market_data_bundle_v3_atomic_ingress(
    input: MarketDataBundleV3AtomicIngressSealInput,
) -> Result<MarketDataBundleV3SealReport, String> {
    seal_market_data_bundle_v3_atomic_ingress_with_cancellation(input, &|| false)
}

pub(crate) fn seal_market_data_bundle_v3_atomic_ingress_with_cancellation(
    input: MarketDataBundleV3AtomicIngressSealInput,
    canceled: &dyn Fn() -> bool,
) -> Result<MarketDataBundleV3SealReport, String> {
    ensure_seal_not_canceled(canceled)?;
    validate_market_data_bundle_v3_atomic_ingress_request(&input.request)?;
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err(format!("batch_rows must be within 1..={MAX_BATCH_ROWS}"));
    }
    let output_root = Path::new(&input.output_root)
        .canonicalize()
        .map_err(|error| format!("atomic ingress output_root: {error}"))?;
    if !output_root.is_dir() {
        return Err("atomic ingress output_root must be a directory".to_string());
    }
    let ingress = TempDirBuilder::new()
        .prefix(".mdbv3-atomic-ingress-")
        .tempdir_in(&output_root)
        .map_err(|error| format!("atomic ingress staging: {error}"))?;
    let mut manifest = input.draft_manifest;
    let execution_path = ingress.path().join(&manifest.tables.execution_rows.path);
    manifest.tables.execution_rows.row_count =
        copy_atomic_ingress_artifact(&input.request.execution_artifact, &execution_path)?;
    ensure_seal_not_canceled(canceled)?;
    if manifest.reference_streams.len() != input.request.reference_artifacts.len() {
        return Err("atomic ingress reference cardinality mismatch".to_string());
    }
    let mut reference_rows = 0usize;
    let reference_streams = manifest.reference_streams.clone();
    for (stream, artifact) in reference_streams
        .iter()
        .zip(input.request.reference_artifacts.iter())
    {
        let feature_id = artifact
            .feature_spec
            .as_ref()
            .and_then(|value| value.get("feature_id"))
            .and_then(Value::as_str)
            .ok_or_else(|| "atomic ingress reference feature_id is required".to_string())?;
        if feature_id != stream.feature_id {
            return Err("atomic ingress reference order or identity mismatch".to_string());
        }
        let spec = manifest
            .tables
            .reference_rows
            .get_mut(feature_id)
            .ok_or_else(|| "atomic ingress reference table is missing".to_string())?;
        let target = ingress.path().join(&spec.path);
        spec.row_count = copy_atomic_ingress_artifact(artifact, &target)?;
        ensure_seal_not_canceled(canceled)?;
        reference_rows = reference_rows
            .checked_add(spec.row_count)
            .ok_or_else(|| "atomic ingress reference row_count overflow".to_string())?;
    }
    if let Some(spec) = manifest.tables.eligibility_mapping.as_mut() {
        spec.row_count = reference_rows;
    }
    let execution_kind = match manifest.execution_stream.session_scope {
        BarSessionScopeV1::Regular => "regular",
        BarSessionScopeV1::TwentyFourSeven => "24x7",
    };
    let mut calendar_windows: BTreeMap<String, (String, Vec<Value>)> = BTreeMap::new();
    calendar_windows.insert(
        manifest.execution_stream.calendar_id.clone(),
        (
            execution_kind.to_string(),
            input.request.execution_artifact.session_windows.clone(),
        ),
    );
    for (stream, artifact) in reference_streams
        .iter()
        .zip(input.request.reference_artifacts.iter())
    {
        let reference_session_kind = if stream.calendar_id == manifest.execution_stream.calendar_id
        {
            execution_kind
        } else {
            "regular"
        };
        let proposed = (
            reference_session_kind.to_string(),
            artifact.session_windows.clone(),
        );
        if let Some(existing) = calendar_windows.get(&stream.calendar_id) {
            if existing != &proposed {
                return Err("atomic ingress calendars disagree on session windows".to_string());
            }
        } else {
            calendar_windows.insert(stream.calendar_id.clone(), proposed);
        }
    }
    for (calendar_id, (session_kind, windows)) in calendar_windows {
        let spec = manifest
            .tables
            .session_windows
            .get_mut(&calendar_id)
            .ok_or_else(|| "atomic ingress session table is missing".to_string())?;
        spec.row_count = windows.len();
        write_atomic_session_windows(
            &ingress.path().join(&spec.path),
            &calendar_id,
            &session_kind,
            &windows,
        )?;
        ensure_seal_not_canceled(canceled)?;
    }
    seal_market_data_bundle_v3_with_cancellation(
        MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output_root.to_string_lossy().into_owned(),
            batch_rows: input.batch_rows,
        },
        canceled,
    )
}
