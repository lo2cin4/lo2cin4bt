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
    validate_atomic_request_coverage(input)?;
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
        AtomicIngressArtifactRole::Execution,
        &mut tokens,
        &mut rows,
        &mut bytes,
    )?;
    for artifact in &input.reference_artifacts {
        validate_atomic_ingress_descriptor(
            artifact,
            AtomicIngressArtifactRole::Reference,
            &mut tokens,
            &mut rows,
            &mut bytes,
        )?;
    }
    if let Some(artifact) = &input.cash_evidence_artifact {
        if artifact.metadata_accounting.reserved_rows
            != input.execution_artifact.metadata_accounting.reserved_rows
        {
            return Err(
                "cash evidence row reservation must match execution row reservation".to_string(),
            );
        }
        validate_atomic_ingress_descriptor(
            artifact,
            AtomicIngressArtifactRole::CashEvidence,
            &mut tokens,
            &mut rows,
            &mut bytes,
        )?;
    }
    if let Some(artifact) = &input.cash_open_quote_artifact {
        validate_atomic_ingress_descriptor(
            artifact,
            AtomicIngressArtifactRole::CashOpenQuote,
            &mut tokens,
            &mut rows,
            &mut bytes,
        )?;
    }
    if let Some(artifact) = &input.stock_basis_action_evidence_artifact {
        validate_atomic_ingress_descriptor(artifact, AtomicIngressArtifactRole::StockBasisAction, &mut tokens, &mut rows, &mut bytes)?;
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum AtomicIngressArtifactRole {
    Execution,
    Reference,
    CashEvidence,
    CashOpenQuote,
    StockBasisAction,
}

fn validate_atomic_request_coverage(
    input: &MarketDataBundleV3AtomicIngressSealRequest,
) -> Result<(), String> {
    let execution_coverage = input.execution_artifact.request_coverage.as_ref();
    let reference_coverages: Vec<_> = input
        .reference_artifacts
        .iter()
        .map(|artifact| artifact.request_coverage.as_ref())
        .collect();
    let opt_in = execution_coverage.is_some() || reference_coverages.iter().any(Option::is_some);
    if !opt_in {
        return Ok(());
    }
    if execution_coverage.is_none() {
        return Err("xm2c-1 atomic request requires execution request_coverage".to_string());
    }
    if reference_coverages.iter().any(Option::is_none) {
        return Err(
            "xm2c-1 atomic request requires request_coverage on every reference".to_string(),
        );
    }
    validate_stream_request_coverage_value(execution_coverage.expect("checked"))?;
    for coverage in reference_coverages {
        validate_stream_request_coverage_value(coverage.expect("checked"))?;
    }
    Ok(())
}
pub(super) fn validate_atomic_ingress_descriptor(
    artifact: &AtomicIngressArtifactDescriptor,
    role: AtomicIngressArtifactRole,
    tokens: &mut BTreeSet<String>,
    rows: &mut usize,
    bytes: &mut usize,
) -> Result<(), String> {
    let execution = role == AtomicIngressArtifactRole::Execution;
    let root = Path::new(&artifact.artifact_root);
    let relative = Path::new(&artifact.artifact_relative_path);
    let raw_relative = artifact.artifact_relative_path.as_str();
    let has_windows_root_or_drive = raw_relative.starts_with('\\')
        || (raw_relative.len() >= 2
            && raw_relative.as_bytes()[0].is_ascii_alphabetic()
            && raw_relative.as_bytes()[1] == b':');
    if !root.is_absolute()
        || relative.as_os_str().is_empty()
        || relative.is_absolute()
        || has_windows_root_or_drive
        || relative.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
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
    match (role, artifact.evidence_schema_version.as_deref()) {
        (AtomicIngressArtifactRole::CashEvidence, None)
        | (AtomicIngressArtifactRole::CashEvidence, Some("cash_execution_evidence.v2"))
        | (AtomicIngressArtifactRole::CashEvidence, Some("cash_execution_evidence.v3")) => {}
        (AtomicIngressArtifactRole::CashEvidence, Some(_)) => {
            return Err("cash evidence schema version is unsupported".to_string())
        }
        (AtomicIngressArtifactRole::StockBasisAction, Some("stock_basis_action_evidence.v1" | "stock_basis_action_evidence.v2")) => {}
        (AtomicIngressArtifactRole::StockBasisAction, _) => return Err("stock basis evidence schema version is unsupported".to_string()),
        (_, Some(_)) => {
            return Err("evidence_schema_version is only valid for cash evidence".to_string())
        }
        _ => {}
    }
    if role == AtomicIngressArtifactRole::Reference {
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
    if let Some(coverage) = &artifact.request_coverage {
        validate_stream_request_coverage_value(coverage)?;
    }
    if artifact.metadata_accounting.reserved_rows == 0
        || artifact.metadata_accounting.reserved_rows > 32_768
        || artifact.metadata_accounting.reserved_encoded_bytes == 0
        || artifact.metadata_accounting.reservation_phase != "before_python_materialization"
    {
        return Err("atomic ingress metadata reservation is invalid".to_string());
    }
    if role != AtomicIngressArtifactRole::CashEvidence {
        *rows = (*rows)
            .checked_add(artifact.metadata_accounting.reserved_rows)
            .ok_or_else(|| "atomic ingress row reservation overflows".to_string())?;
    }
    *bytes = (*bytes)
        .checked_add(artifact.metadata_accounting.reserved_encoded_bytes)
        .ok_or_else(|| "atomic ingress byte reservation overflows".to_string())?;
    Ok(())
}

fn validate_manifest_request_coverage(
    manifest: &MarketDataBundleV3,
    request: &MarketDataBundleV3AtomicIngressSealRequest,
) -> Result<(), String> {
    let manifest_execution = manifest.execution_stream.request_coverage.as_ref();
    use crate::binance_market_data_ingress::BinanceMarket;
    let declared = manifest.execution_stream.market_type.unwrap_or_default();
    let supplied_account = request.execution_artifact.source_identity.get("account_inputs")
        .map(|v| serde_json::from_value::<crate::perpetual_account_data::AccountInputDescriptor>(v.clone()))
        .transpose().map_err(|e| format!("account_inputs descriptor invalid: {e}"))?;
    if supplied_account != manifest.execution_stream.account_inputs {
        return Err("account_inputs identity mismatch between request and manifest".into());
    }
    let supplied: BinanceMarket = match request.execution_artifact.source_identity.get("market_type") {
        None => BinanceMarket::Spot,
        Some(value) => serde_json::from_value(value.clone()).map_err(|_| "invalid execution market_type")?,
    };
    if declared != supplied || (manifest.execution_stream.market_type.is_some()
        && manifest.execution_stream.provider_id != "binance") {
        return Err("execution market_type identity mismatch".into());
    }
    if declared == BinanceMarket::UsdtPerpetual && request.cash_evidence_artifact.is_some() {
        return Err("perpetual data cannot provide cash evidence".into());
    }
    let manifest_references: Vec<_> = manifest
        .reference_streams
        .iter()
        .map(|stream| stream.request_coverage.as_ref())
        .collect();
    let request_execution = request.execution_artifact.request_coverage.as_ref();
    let request_references: Vec<_> = request
        .reference_artifacts
        .iter()
        .map(|artifact| artifact.request_coverage.as_ref())
        .collect();
    let opt_in = manifest.request_coverage_contract_version.is_some()
        || manifest_execution.is_some()
        || manifest_references.iter().any(Option::is_some)
        || request_execution.is_some()
        || request_references.iter().any(Option::is_some);
    if !opt_in {
        return Ok(());
    }
    if manifest.request_coverage_contract_version.as_deref() != Some("xm2c-1") {
        return Err("xm2c-1 manifest request_coverage contract version is required".to_string());
    }
    if request_execution.is_none() || manifest_execution.is_none() {
        return Err(
            "xm2c-1 execution request_coverage is missing from request or manifest".to_string(),
        );
    }
    if manifest_references.len() != request_references.len() {
        return Err("xm2c-1 reference coverage cardinality mismatch".to_string());
    }
    if manifest_references.iter().any(Option::is_none)
        || request_references.iter().any(Option::is_none)
    {
        return Err("xm2c-1 reference request_coverage is missing".to_string());
    }
    if manifest_execution != request_execution {
        return Err(
            "xm2c-1 execution request_coverage differs between request and manifest".to_string(),
        );
    }
    for (manifest_coverage, request_coverage) in manifest_references.iter().zip(request_references)
    {
        if *manifest_coverage != request_coverage {
            return Err(
                "xm2c-1 reference request_coverage differs between request and manifest"
                    .to_string(),
            );
        }
    }
    validate_stream_request_coverage_value(manifest_execution.expect("checked"))?;
    for coverage in manifest_references {
        validate_stream_request_coverage_value(coverage.expect("checked"))?;
    }
    Ok(())
}
pub(super) fn atomic_ingress_parquet_rows(path: &Path) -> Result<usize, String> {
    let file = open_preflighted_parquet_with_id(path, "atomic_ingress")?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| format!("atomic ingress parquet metadata: {error}"))?;
    validate_parquet_row_group_budgets_with_id(builder.metadata().row_groups(), "atomic_ingress")?;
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
    if windows.is_empty() {
        return Err("atomic ingress session window batch is invalid".to_string());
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
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(|error| format!("atomic ingress session staging: {error}"))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(MAX_BATCH_ROWS))
        .build();
    let mut writer = ArrowWriter::try_new(file, Arc::clone(&schema), Some(properties))
        .map_err(|error| format!("atomic ingress session writer: {error}"))?;
    for chunk in windows.chunks(MAX_BATCH_ROWS) {
        let mut labels = Vec::with_capacity(chunk.len());
        let mut opens = Vec::with_capacity(chunk.len());
        let mut closes = Vec::with_capacity(chunk.len());
        for item in chunk {
            let label = item
                .get("session_label")
                .and_then(Value::as_str)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| "atomic ingress session_label is required".to_string())?;
            let open = atomic_window_timestamp(item, "open_timestamp")?;
            let close = atomic_window_timestamp(item, "close_timestamp")?;
            if close <= open {
                return Err("atomic ingress session window is not ordered".to_string());
            }
            labels.push(label);
            opens.push(open);
            closes.push(close);
        }
        let count = chunk.len();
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
        writer
            .write(&batch)
            .map_err(|error| format!("atomic ingress session write: {error}"))?;
    }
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

fn prepare_atomic_ingress_destination(root: &Path, relative: &str) -> Result<PathBuf, String> {
    let relative_path = Path::new(relative);
    if relative_path.is_absolute()
        || relative_path.components().any(|component| {
            matches!(
                component,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err("atomic ingress table path must be a relative contained path".to_string());
    }
    let destination = root.join(relative_path);
    let parent = destination
        .parent()
        .ok_or_else(|| "atomic ingress table path has no parent".to_string())?;
    std::fs::create_dir_all(parent)
        .map_err(|error| format!("atomic ingress destination parent: {error}"))?;
    Ok(destination)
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
    validate_manifest_request_coverage(&manifest, &input.request)?;
    let execution_path =
        prepare_atomic_ingress_destination(ingress.path(), &manifest.tables.execution_rows.path)?;
    let execution_row_count =
        copy_atomic_ingress_artifact(&input.request.execution_artifact, &execution_path)?;
    if manifest.execution_stream.provider_id == "binance" {
        crate::binance_market_data_ingress::validate_market_artifact(
            &execution_path, manifest.execution_stream.market_type.unwrap_or_default(),
        )?;
    }
    manifest.tables.execution_rows.row_count = execution_row_count;
    if let Some(desc) = &manifest.execution_stream.account_inputs {
        crate::perpetual_account_data::copy_artifact(
            Path::new(&input.request.execution_artifact.artifact_root), ingress.path(), desc,
            &manifest.execution_stream.symbols,
        )?;
    }
    ensure_seal_not_canceled(canceled)?;
    if let Some(spec) = manifest.tables.cash_execution_evidence.as_mut() {
        let artifact = input
            .request
            .cash_evidence_artifact
            .as_ref()
            .ok_or_else(|| {
                "cash execution evidence table requires cash_evidence_artifact".to_string()
            })?;
        match artifact.evidence_schema_version.as_deref() {
            None if spec.role == "cash_execution_evidence" => {}
            Some("cash_execution_evidence.v2")
                if matches!(
                    spec.role.as_str(),
                    "cash_execution_evidence" | "cash_execution_evidence_v2"
                ) =>
            {
                spec.role = "cash_execution_evidence_v2".to_string();
            }
            Some("cash_execution_evidence.v3")
                if matches!(
                    spec.role.as_str(),
                    "cash_execution_evidence" | "cash_execution_evidence_v3"
                ) =>
            {
                spec.role = "cash_execution_evidence_v3".to_string();
            }
            _ => {
                return Err(
                    "cash evidence descriptor version and manifest role are inconsistent"
                        .to_string(),
                )
            }
        }
        let target = prepare_atomic_ingress_destination(ingress.path(), &spec.path)?;
        spec.row_count = copy_atomic_ingress_artifact(artifact, &target)?;
        if matches!(spec.role.as_str(), "cash_execution_evidence_v2" | "cash_execution_evidence_v3")
            && (spec.row_count != artifact.metadata_accounting.reserved_rows
                || spec.row_count != execution_row_count)
        {
            return Err(
                "dual-price cash evidence rows must equal the execution row count and reserved row count"
                    .to_string(),
            );
        }
        ensure_seal_not_canceled(canceled)?;
    } else if input.request.cash_evidence_artifact.is_some() {
        return Err(
            "cash_evidence_artifact requires cash_execution_evidence table in manifest".to_string(),
        );
    }
    if let Some(spec) = manifest.tables.cash_open_quote_evidence.as_mut() {
        let artifact = input
            .request
            .cash_open_quote_artifact
            .as_ref()
            .ok_or_else(|| {
                "cash open quote evidence table requires cash_open_quote_artifact".to_string()
            })?;
        let target = prepare_atomic_ingress_destination(ingress.path(), &spec.path)?;
        spec.row_count = copy_atomic_ingress_artifact(artifact, &target)?;
        if spec.row_count != artifact.metadata_accounting.reserved_rows {
            return Err(
                "cash open quote artifact rows differ from the reserved row count".to_string(),
            );
        }
        ensure_seal_not_canceled(canceled)?;
    } else if input.request.cash_open_quote_artifact.is_some() {
        return Err(
            "cash_open_quote_artifact requires cash_open_quote_evidence table in manifest"
                .to_string(),
        );
    }
    if let Some(spec) = manifest.tables.stock_basis_action_evidence.as_mut() {
        let artifact = input.request.stock_basis_action_evidence_artifact.as_ref()
            .ok_or_else(|| "stock basis table requires stock evidence artifact".to_string())?;
        spec.stock_price_basis_policy = artifact.feature_spec.as_ref().and_then(|value|value.get("stock_price_basis_policy")).cloned();
        let target = prepare_atomic_ingress_destination(ingress.path(), &spec.path)?;
        spec.row_count = copy_atomic_ingress_artifact(artifact, &target)?;
        if spec.row_count != artifact.metadata_accounting.reserved_rows || spec.row_count < execution_row_count {
            return Err("stock basis evidence reservation/parent coverage mismatch".to_string());
        }
        ensure_seal_not_canceled(canceled)?;
    } else if input.request.stock_basis_action_evidence_artifact.is_some() {
        return Err("stock evidence artifact requires stock basis table".to_string());
    }
    prepare_stock_ingress(&mut manifest, ingress.path(), &execution_path)?;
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
        let target = prepare_atomic_ingress_destination(ingress.path(), &spec.path)?;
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
        let session_path = prepare_atomic_ingress_destination(ingress.path(), &spec.path)?;
        write_atomic_session_windows(&session_path, &calendar_id, &session_kind, &windows)?;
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

pub(crate) fn prepare_stock_ingress(
    manifest: &mut MarketDataBundleV3,
    ingress: &Path,
    execution_path: &Path,
) -> Result<(), String> {
    if let Some(stock) = &manifest.tables.stock_basis_action_evidence {
        let policy=stock.stock_price_basis_policy.as_ref();
        if policy.is_some_and(super::stock_share_units::restores) {
            let original=super::stock_basis_actions::read_stock_basis_rows(&ingress.join(&stock.path))?;
            let cash=manifest.tables.cash_execution_evidence.as_mut().ok_or("restored stock requires cash evidence")?;
            if cash.role!="cash_execution_evidence_v3" {return Err("restored stock requires original float-bit evidence v3".into());}
            cash.stock_price_basis_policy=policy.cloned();
            let derived_path="execution/restored_cash_execution_evidence.parquet";
            let derived=prepare_atomic_ingress_destination(ingress,derived_path)?;
            super::stock_share_units::derive_execution_evidence(&ingress.join(&cash.path),&derived,&original,policy.unwrap())?;
            cash.source_derivation_input=Some(SourceDerivationInput {path:cash.path.clone(),sha256:sha256_file(&ingress.join(&cash.path))?});
            cash.path=derived_path.into();
        } else {
            let original=super::stock_basis_actions::read_stock_basis_rows(&ingress.join(&stock.path))?;
            if original.values().any(|row|row.source_basis=="provider_split_adjusted" && row.stock_splits!=Some(0.0)) {
                return Err("execution_basis_unresolved: zero-only source has nonzero/unknown splits".into());
            }
        }
    }
    if let Some(stock) = &manifest.tables.stock_basis_action_evidence {
        let projected_path = "execution/stock_decision_rows.parquet";
        let projected = prepare_atomic_ingress_destination(ingress, projected_path)?;
        super::stock_basis_actions::project_decision_rows(execution_path, &projected, &ingress.join(&stock.path), manifest.execution_stream.price_basis != crate::engine_request::BarPriceBasisV1::Raw, stock.stock_price_basis_policy.as_ref())?;
        manifest.tables.execution_rows.path = projected_path.to_string();
    }
    Ok(())
}
