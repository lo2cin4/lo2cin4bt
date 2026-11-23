use super::*;

fn evidence_processing_order(manifest: &MarketDataBundleV3) -> Vec<&TableSpec> {
    let mut tables = flattened_tables(manifest);
    tables.sort_by_key(|spec| match spec.role.as_str() {
        "execution_rows" => 0,
        "stock_basis_action_evidence_v1" | "stock_basis_action_evidence_v2" => 1,
        "cash_execution_evidence" => if manifest.tables.stock_basis_action_evidence.is_some() { 2 } else { 1 },
        "cash_execution_evidence_v2" | "cash_execution_evidence_v3" if manifest.tables.stock_basis_action_evidence.is_some() => 2,
        "session_windows" => 2,
        "cash_open_quote_evidence_v1" => 3,
        _ => 4,
    });
    tables
}

pub fn seal_market_data_bundle_v3(
    input: MarketDataBundleV3SealInput,
) -> Result<MarketDataBundleV3SealReport, String> {
    seal_market_data_bundle_v3_with_cancellation(input, &|| false)
}

pub(super) fn ensure_seal_not_canceled(canceled: &dyn Fn() -> bool) -> Result<(), String> {
    if canceled() {
        Err("market_data_bundle_v3_seal_canceled".to_string())
    } else {
        Ok(())
    }
}

pub(crate) fn seal_market_data_bundle_v3_with_cancellation(
    input: MarketDataBundleV3SealInput,
    canceled: &dyn Fn() -> bool,
) -> Result<MarketDataBundleV3SealReport, String> {
    ensure_seal_not_canceled(canceled)?;
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err(format!("batch_rows must be within 1..={MAX_BATCH_ROWS}"));
    }
    let ingress_root = Path::new(&input.ingress_root)
        .canonicalize()
        .map_err(|error| format!("ingress_root cannot be resolved: {error}"))?;
    let output_root = Path::new(&input.output_root)
        .canonicalize()
        .map_err(|error| format!("output_root cannot be resolved: {error}"))?;
    if !ingress_root.is_dir() || !output_root.is_dir() || ingress_root == output_root {
        return Err("ingress_root and output_root must be distinct directories".to_string());
    }
    let mut manifest = input.draft_manifest;
    normalize_draft_identities(&mut manifest);
    validate_manifest_contract(&manifest)?;

    let owner_token = new_scratch_owner_token(&manifest.bundle_id)?;
    let staging_name = format!("{SEAL_STAGING_PREFIX}{owner_token}");
    let staging_path = output_root.join(&staging_name);
    let control_path = output_root.join(format!("{SEAL_CONTROL_PREFIX}{owner_token}"));
    // Creation and recovery share one fixed lock outside the rename tree.  No
    // recovery scan can observe the control directory between its creation and
    // a complete immutable initial marker.
    let global_lock = lock_seal_global(&output_root)?;
    let stale_staging_recovered =
        recover_stale_seal_transactions_locked(&output_root, input.batch_rows)?;
    std::fs::create_dir(&control_path).map_err(|error| format!("atomic seal sidecar: {error}"))?;
    let control_lock_path = control_path.join("owner.lock");
    let control_lock = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .open(&control_lock_path)
        .map_err(|error| format!("atomic seal owner lock: {error}"))?;
    control_lock
        .lock_exclusive()
        .map_err(|error| format!("atomic seal owner lock: {error}"))?;
    debug_pause_at_seal_point("after_control_lock");
    let initial_marker = SealTransactionMarker {
        schema_version: SEAL_STAGING_MARKER_SCHEMA.to_string(),
        cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
        owner_token: owner_token.clone(),
        staging_name: staging_name.clone(),
        final_name: None,
        phase: "initial".to_string(),
    };
    write_immutable_seal_marker(
        &control_path,
        SEAL_INITIAL_MARKER_NAME,
        SEAL_INITIAL_MARKER_TEMP_NAME,
        &initial_marker,
    )?;
    debug_pause_at_seal_point("after_initial");
    unlock_seal_global(global_lock)?;
    // `sidecar` is deliberately declared before `staging` so that on any early
    // error, cancellation, or idempotent return, Rust drops `staging` first
    // while `sidecar` still holds `owner.lock`, and then `sidecar` removes its
    // markers before releasing `owner.lock`.
    let mut sidecar = SealSidecar {
        output_root: output_root.clone(),
        path: control_path,
        lock_path: control_lock_path,
        lock: Some(control_lock),
        recovery_required: false,
        cleaned_up: false,
    };
    debug_pause_at_seal_point("after_sidecar");
    std::fs::create_dir(&staging_path).map_err(|error| format!("atomic seal staging: {error}"))?;
    let mut staging = SealStagingGuard {
        path: staging_path,
        committed: false,
    };
    write_immutable_seal_marker(
        &staging.path,
        STAGING_INITIAL_MARKER_NAME,
        STAGING_INITIAL_MARKER_TEMP_NAME,
        &initial_marker,
    )?;
    debug_pause_at_seal_point("after_staging");
    if let Some(desc) = &manifest.execution_stream.account_inputs {
        crate::perpetual_account_data::copy_artifact(&ingress_root, &staging.path, desc, &manifest.execution_stream.symbols)?;
    }
    for spec in flattened_tables(&manifest) {
        if let Some(original)=super::stock_share_units::verify_derivation_input(&ingress_root,spec)? {
            let relative=&spec.source_derivation_input.as_ref().unwrap().path;
            let destination=staging.path.join(relative);
            if destination.exists() {return Err("derivation input staging collision".into());}
            if let Some(parent)=destination.parent() {std::fs::create_dir_all(parent).map_err(|e|e.to_string())?;}
            std::fs::copy(original,destination).map_err(|e|e.to_string())?;
        }
    }
    let evidence_path = staging.path.join(".seal-evidence.sqlite3");
    let mut database = Connection::open(&evidence_path).map_err(|error| error.to_string())?;
    prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT)?;
    let mut state = ReplayState::default();
    let specs: Vec<TableSpec> = evidence_processing_order(&manifest)
        .into_iter()
        .filter(|spec| spec.role != "eligibility_mapping")
        .cloned()
        .collect();
    let mut reports = BTreeMap::new();
    for spec in &specs {
        ensure_seal_not_canceled(canceled)?;
        let report = seal_table_from_ingress(
            &ingress_root,
            &staging.path,
            spec,
            input.batch_rows,
            &mut database,
            &mut state,
        )?;
        reports.insert(report.table_id.clone(), report);
    }
    if !manifest.reference_streams.is_empty() {
        ensure_seal_not_canceled(canceled)?;
        let eligibility_spec = manifest
            .tables
            .eligibility_mapping
            .clone()
            .ok_or_else(|| "eligibility_mapping table is missing".to_string())?;
        let report = derive_eligibility_mapping(
            &manifest,
            &staging.path,
            &eligibility_spec,
            input.batch_rows,
            &database,
            &mut state,
        )?;
        manifest
            .tables
            .eligibility_mapping
            .as_mut()
            .ok_or_else(|| "eligibility_mapping table is missing".to_string())?
            .row_count = report.row_count;
        reports.insert(report.table_id.clone(), report);
    }
    validate_cash_open_quote_bindings(&manifest, &database)?;
    apply_sealed_table_identities(&mut manifest, &reports)?;
    debug_corrupt_staged_table(&staging.path, &manifest)?;
    // Do not trust in-memory batches handed to ArrowWriter.  Re-open every
    // staged Parquet file and independently replay the exact bytes which may
    // become public before creating manifest.json.
    drop(database);
    std::fs::remove_file(&evidence_path)
        .map_err(|error| format!("seal ingress evidence cleanup: {error}"))?;
    let mut database = Connection::open(&evidence_path).map_err(|error| error.to_string())?;
    prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT)?;
    let mut verification_state = ReplayState::default();
    let mut verification_consumer = NoopReplayBatchConsumer;
    for spec in evidence_processing_order(&manifest) {
        replay_table(
            &staging.path,
            spec,
            input.batch_rows,
            &mut database,
            &mut verification_state,
            &mut verification_consumer,
        )?;
    }
    validate_raw_stream_bindings(&manifest, &database)?;
    validate_account_input_window(&manifest, &database)?;
    validate_cash_open_quote_bindings(&manifest, &database)?;
    validate_recomputed_eligibility(&manifest, &database)?;
    drop(database);
    std::fs::remove_file(&evidence_path)
        .map_err(|error| format!("seal evidence cleanup: {error}"))?;

    manifest.seal.state = "sealed".to_string();
    manifest.seal.content_hash = "0".repeat(64);
    manifest.bundle_id = format!("mdbv3-sha256-{}", "0".repeat(64));
    let content_hash = recompute_seal_hash(&manifest)?;
    manifest.seal.content_hash = content_hash.clone();
    manifest.bundle_id = format!("mdbv3-sha256-{content_hash}");
    validate_manifest_contract(&manifest)?;

    let final_root = output_root.join(&manifest.bundle_id);
    if final_root
        .try_exists()
        .map_err(|error| format!("atomic seal target: {error}"))?
    {
        let metadata = std::fs::symlink_metadata(&final_root)
            .map_err(|error| format!("atomic seal target: {error}"))?;
        if !metadata.is_dir()
            || metadata.file_type().is_symlink()
            || is_windows_reparse_point(&metadata)
        {
            return Err("atomic seal target must be a non-reparse directory".to_string());
        }
        let existing_manifest = read_sealed_manifest(&final_root)?;
        if existing_manifest.bundle_id != manifest.bundle_id
            || existing_manifest.seal.content_hash != content_hash
        {
            return Err("atomic seal target conflicts with a different identity".to_string());
        }
        replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
            manifest: existing_manifest,
            bundle_root: final_root.to_string_lossy().into_owned(),
            batch_rows: input.batch_rows,
        })?;
        return Ok(MarketDataBundleV3SealReport {
            status: "pass".to_string(),
            bundle_id: manifest.bundle_id,
            content_hash,
            bundle_root: final_root.to_string_lossy().into_owned(),
            idempotent: true,
            row_count: state.rows,
            batch_count: state.batches,
            peak_batch_rows: state.peak_batch_rows,
            stale_staging_recovered,
        });
    }

    let ready_marker = SealTransactionMarker {
        schema_version: SEAL_STAGING_MARKER_SCHEMA.to_string(),
        cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
        owner_token,
        staging_name,
        final_name: Some(manifest.bundle_id.clone()),
        phase: "ready_to_commit".to_string(),
    };
    write_immutable_seal_marker(
        &sidecar.path,
        SEAL_READY_MARKER_NAME,
        SEAL_READY_MARKER_TEMP_NAME,
        &ready_marker,
    )?;
    write_immutable_seal_marker(
        &staging.path,
        STAGING_READY_MARKER_NAME,
        STAGING_READY_MARKER_TEMP_NAME,
        &ready_marker,
    )?;
    debug_pause_at_seal_point("after_ready");
    // Manifest is deliberately the final file created in staging.
    let manifest_path = staging.path.join("manifest.json");
    let manifest_bytes = serde_json::to_vec_pretty(&manifest)
        .map_err(|error| format!("seal manifest serialize: {error}"))?;
    let mut manifest_file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&manifest_path)
        .map_err(|error| format!("seal manifest create: {error}"))?;
    manifest_file
        .write_all(&manifest_bytes)
        .and_then(|_| manifest_file.sync_all())
        .map_err(|error| format!("seal manifest flush: {error}"))?;
    drop(manifest_file);
    sync_directory_tree(&staging.path)?;
    debug_pause_at_seal_point("pre_rename");
    ensure_seal_not_canceled(canceled)?;
    if let Err(rename_error) = std::fs::rename(&staging.path, &final_root) {
        if final_root.try_exists().unwrap_or(false) {
            let metadata = std::fs::symlink_metadata(&final_root)
                .map_err(|error| format!("atomic seal collision: {error}"))?;
            if metadata.is_dir()
                && !metadata.file_type().is_symlink()
                && !is_windows_reparse_point(&metadata)
            {
                let existing = read_sealed_manifest(&final_root)?;
                if existing.bundle_id == manifest.bundle_id
                    && existing.seal.content_hash == content_hash
                    && replay_market_data_bundle_v3(MarketDataBundleV3ReplayInput {
                        manifest: existing,
                        bundle_root: final_root.to_string_lossy().into_owned(),
                        batch_rows: input.batch_rows,
                    })
                    .is_ok()
                {
                    return Ok(MarketDataBundleV3SealReport {
                        status: "pass".to_string(),
                        bundle_id: manifest.bundle_id,
                        content_hash,
                        bundle_root: final_root.to_string_lossy().into_owned(),
                        idempotent: true,
                        row_count: state.rows,
                        batch_count: state.batches,
                        peak_batch_rows: state.peak_batch_rows,
                        stale_staging_recovered,
                    });
                }
            }
        }
        return Err(format!("atomic seal rename: {rename_error}"));
    }
    staging.committed = true;
    // After rename, final publication has committed.  Any subsequent failure
    // must preserve the authoritative sidecar for deterministic recovery.
    sidecar.recovery_required = true;
    debug_pause_at_seal_point("post_rename");
    // The open owner lock is in an output-root sidecar, so it crosses the
    // rename commit point without making Windows rename an open-handle tree.
    cleanup_final_seal_markers(&final_root)?;
    sidecar.cleanup()?;
    sync_directory(&final_root)?;
    sync_directory(&output_root)?;

    Ok(MarketDataBundleV3SealReport {
        status: "pass".to_string(),
        bundle_id: manifest.bundle_id,
        content_hash,
        bundle_root: final_root.to_string_lossy().into_owned(),
        idempotent: false,
        row_count: state.rows,
        batch_count: state.batches,
        peak_batch_rows: state.peak_batch_rows,
        stale_staging_recovered,
    })
}

pub(super) fn apply_sealed_table_identities(
    manifest: &mut MarketDataBundleV3,
    reports: &BTreeMap<String, MarketDataTableReplayReport>,
) -> Result<(), String> {
    for (table_id, report) in reports {
        let hash = &report.logical_rows_hash;
        let table = if table_id == "execution_rows" {
            &mut manifest.tables.execution_rows
        } else if table_id == "cash_execution_evidence" {
            manifest
                .tables
                .cash_execution_evidence
                .as_mut()
                .ok_or_else(|| "cash_execution_evidence table is missing".to_string())?
        } else if table_id == "cash_open_quote_evidence" {
            manifest
                .tables
                .cash_open_quote_evidence
                .as_mut()
                .ok_or_else(|| "cash_open_quote_evidence table is missing".to_string())?
        } else if table_id == "stock_basis_action_evidence" {
            manifest.tables.stock_basis_action_evidence.as_mut().ok_or_else(|| "stock basis table is missing".to_string())?
        } else if table_id == "eligibility_mapping" {
            manifest
                .tables
                .eligibility_mapping
                .as_mut()
                .ok_or_else(|| "eligibility_mapping table is missing".to_string())?
        } else if let Some(key) = table_id.strip_prefix("reference_rows.") {
            manifest
                .tables
                .reference_rows
                .get_mut(key)
                .ok_or_else(|| format!("reference table {key} is missing"))?
        } else if let Some(key) = table_id.strip_prefix("session_windows.") {
            manifest
                .tables
                .session_windows
                .get_mut(key)
                .ok_or_else(|| format!("session table {key} is missing"))?
        } else {
            return Err(format!("unsupported table identity {table_id}"));
        };
        table.logical_rows_hash = hash.clone();
        for unit in manifest
            .lineage
            .source_units
            .get_mut(table_id)
            .ok_or_else(|| format!("source units missing for {table_id}"))?
        {
            unit.logical_rows_hash = hash.clone();
        }
        if table_id == "execution_rows" {
            manifest.lineage.execution.source_hash = hash.clone();
        } else if let Some(key) = table_id.strip_prefix("reference_rows.") {
            manifest
                .lineage
                .references
                .get_mut(key)
                .ok_or_else(|| format!("reference lineage {key} is missing"))?
                .source_hash = hash.clone();
        } else if let Some(key) = table_id.strip_prefix("session_windows.") {
            manifest
                .calendars
                .get_mut(key)
                .ok_or_else(|| format!("calendar {key} is missing"))?
                .logical_rows_hash = hash.clone();
        }
    }
    Ok(())
}

pub(super) fn seal_table_from_ingress(
    ingress_root: &Path,
    staging_root: &Path,
    spec: &TableSpec,
    batch_rows: usize,
    database: &mut Connection,
    state: &mut ReplayState,
) -> Result<MarketDataTableReplayReport, String> {
    let source_path = safe_bundle_path(ingress_root, &spec.path)?;
    let destination_path = safe_staging_path(staging_root, &spec.path)?;
    if let Some(parent) = destination_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("seal table directory: {error}"))?;
    }
    let source = open_preflighted_parquet(&source_path, spec)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(source)
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let row_group_count = builder.metadata().num_row_groups();
    validate_parquet_row_group_budgets(builder.metadata().row_groups(), spec)?;
    validate_arrow_schema(builder.schema().fields(), spec)?;
    let schema = builder.schema().clone();
    let reader = builder
        .with_batch_size(batch_rows)
        .build()
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let destination = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&destination_path)
        .map_err(|error| format!("{} staging: {error}", spec.table_id))?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(WRITER_TARGET_ROW_GROUP_ROWS))
        .set_max_row_group_bytes(Some(MAX_ROW_GROUP_UNCOMPRESSED_BYTES as usize))
        .build();
    let mut writer = ArrowWriter::try_new(destination, schema, Some(properties))
        .map_err(|error| format!("{} writer: {error}", spec.table_id))?;
    let mut hasher = Sha256::new();
    start_logical_row_hash(&mut hasher, spec)?;
    let mut row_count = 0usize;
    let mut batch_count = 0usize;
    let mut last_order_keys: BTreeMap<String, (i64, String)> = BTreeMap::new();
    let mut writer_checked_row_groups = 0usize;
    let mut writer_in_progress_decoded_bytes = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| format!("{}: {error}", spec.table_id))?;
        if batch.num_rows() == 0 || batch.num_rows() > batch_rows {
            return Err(format!(
                "{} produced an invalid record batch",
                spec.table_id
            ));
        }
        if batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES {
            return Err(format!(
                "{} decoded Arrow batch exceeds the 64MiB server ceiling",
                spec.table_id
            ));
        }
        validate_arrow_schema(batch.schema_ref().fields(), spec)?;
        let transaction = database.transaction().map_err(|error| error.to_string())?;
        for row in 0..batch.num_rows() {
            hash_logical_row(&mut hasher, &batch, row, spec)?;
            capture_evidence(&transaction, &batch, row, spec, &mut last_order_keys)?;
        }
        transaction.commit().map_err(|error| error.to_string())?;
        let batch_decoded_bytes = batch.get_array_memory_size();
        let would_exceed_rows = writer
            .in_progress_rows()
            .checked_add(batch.num_rows())
            .is_none_or(|rows| rows > WRITER_TARGET_ROW_GROUP_ROWS);
        let would_exceed_decoded_bytes = writer_in_progress_decoded_bytes
            .checked_add(batch_decoded_bytes)
            .is_none_or(|bytes| bytes > MAX_DECODED_BATCH_BYTES);
        if writer.in_progress_rows() > 0 && (would_exceed_rows || would_exceed_decoded_bytes) {
            flush_and_validate_seal_writer(&mut writer, &mut writer_checked_row_groups, spec)?;
            writer_in_progress_decoded_bytes = 0;
        }
        writer
            .write(&batch)
            .map_err(|error| format!("{} writer: {error}", spec.table_id))?;
        if writer.flushed_row_groups().len() > writer_checked_row_groups {
            validate_parquet_row_group_budgets(writer.flushed_row_groups(), spec)?;
            writer_checked_row_groups = writer.flushed_row_groups().len();
            // The writer may have split the current batch at its own byte
            // limit.  Conservatively account the whole batch to any remainder.
            writer_in_progress_decoded_bytes = if writer.in_progress_rows() == 0 {
                0
            } else {
                batch_decoded_bytes
            };
        } else {
            writer_in_progress_decoded_bytes = writer_in_progress_decoded_bytes
                .checked_add(batch_decoded_bytes)
                .ok_or_else(|| format!("{} writer byte accounting overflow", spec.table_id))?;
        }
        row_count += batch.num_rows();
        batch_count += 1;
        state.batches += 1;
        state.peak_batch_rows = state.peak_batch_rows.max(batch.num_rows());
    }
    if row_count != spec.row_count {
        return Err(format!(
            "{} row_count mismatch: declared {}, found {row_count}",
            spec.table_id, spec.row_count
        ));
    }
    flush_and_validate_seal_writer(&mut writer, &mut writer_checked_row_groups, spec)?;
    writer
        .close()
        .map_err(|error| format!("{} writer close: {error}", spec.table_id))?;
    OpenOptions::new()
        .write(true)
        .open(&destination_path)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("{} flush: {error}", spec.table_id))?;
    let logical_rows_hash = format!("{:x}", hasher.finalize());
    state.rows += row_count;
    state.row_groups += row_group_count;
    Ok(MarketDataTableReplayReport {
        table_id: spec.table_id.clone(),
        role: spec.role.clone(),
        row_count,
        row_group_count,
        batch_count,
        logical_rows_hash,
    })
}

pub(super) fn flush_and_validate_seal_writer(
    writer: &mut ArrowWriter<File>,
    checked_row_groups: &mut usize,
    spec: &TableSpec,
) -> Result<(), String> {
    writer
        .flush()
        .map_err(|error| format!("{} writer flush: {error}", spec.table_id))?;
    validate_parquet_row_group_budgets(writer.flushed_row_groups(), spec)?;
    *checked_row_groups = writer.flushed_row_groups().len();
    Ok(())
}

pub(super) fn safe_staging_path(root: &Path, relative: &str) -> Result<PathBuf, String> {
    let relative_path = Path::new(relative);
    if relative_path.is_absolute()
        || relative_path.components().any(|part| {
            matches!(
                part,
                Component::ParentDir | Component::RootDir | Component::Prefix(_)
            )
        })
    {
        return Err(format!("unsafe MarketDataBundle table path: {relative}"));
    }
    Ok(root.join(relative_path))
}

pub(super) fn validate_parquet_row_group_budgets(
    groups: &[RowGroupMetaData],
    spec: &TableSpec,
) -> Result<(), String> {
    validate_parquet_row_group_budgets_with_id(groups, &spec.table_id)
}

pub(super) fn validate_parquet_row_group_budgets_with_id(
    groups: &[RowGroupMetaData],
    table_id: &str,
) -> Result<(), String> {
    if groups.len() > MAX_PARQUET_ROW_GROUPS {
        return Err(format!(
            "{table_id} Parquet file exceeds the {MAX_PARQUET_ROW_GROUPS} row-group server ceiling"
        ));
    }
    if groups
        .iter()
        .any(|group| group.total_byte_size() > MAX_ROW_GROUP_UNCOMPRESSED_BYTES)
    {
        return Err(format!(
            "{table_id} Parquet row group exceeds the 64MiB pre-decode ceiling"
        ));
    }
    Ok(())
}

pub(super) fn open_preflighted_parquet(path: &Path, spec: &TableSpec) -> Result<File, String> {
    open_preflighted_parquet_with_id(path, &spec.table_id)
}

pub(super) fn open_preflighted_parquet_with_id(
    path: &Path,
    table_id: &str,
) -> Result<File, String> {
    let mut file = File::open(path).map_err(|error| format!("{table_id}: {error}"))?;
    let file_bytes = file
        .metadata()
        .map_err(|error| format!("{table_id} Parquet metadata preflight: {error}"))?
        .len();
    if file_bytes < 8 {
        return Err(format!("{table_id} Parquet footer is shorter than 8 bytes"));
    }
    file.seek(SeekFrom::End(-8))
        .map_err(|error| format!("{table_id} Parquet footer seek: {error}"))?;
    let mut footer = [0_u8; 8];
    file.read_exact(&mut footer)
        .map_err(|error| format!("{table_id} Parquet footer read: {error}"))?;
    if &footer[4..] != b"PAR1" {
        return Err(format!("{table_id} Parquet footer magic is invalid"));
    }
    let metadata_bytes = u32::from_le_bytes(footer[..4].try_into().unwrap()) as u64;
    if metadata_bytes > MAX_PARQUET_FOOTER_METADATA_BYTES {
        return Err(format!(
            "{table_id} Parquet footer metadata exceeds the 16MiB server ceiling"
        ));
    }
    if metadata_bytes
        .checked_add(8)
        .is_none_or(|required| required > file_bytes)
    {
        return Err(format!(
            "{table_id} Parquet footer metadata length exceeds file size"
        ));
    }
    file.seek(SeekFrom::Start(0))
        .map_err(|error| format!("{table_id} Parquet rewind: {error}"))?;
    Ok(file)
}

pub(super) fn read_sealed_manifest(root: &Path) -> Result<MarketDataBundleV3, String> {
    let path = root.join("manifest.json");
    let mut text = String::new();
    File::open(&path)
        .map_err(|error| format!("existing seal manifest: {error}"))?
        .take((ENGINE_MANIFEST_MAX_BYTES + 1) as u64)
        .read_to_string(&mut text)
        .map_err(|error| format!("existing seal manifest: {error}"))?;
    if text.len() > ENGINE_MANIFEST_MAX_BYTES {
        return Err("existing seal manifest exceeds resource limit".to_string());
    }
    serde_json::from_str(&text).map_err(|error| format!("existing seal manifest: {error}"))
}

pub(super) fn sync_directory_tree(root: &Path) -> Result<(), String> {
    let mut directories = Vec::new();
    for entry in std::fs::read_dir(root).map_err(|error| format!("seal staging sync: {error}"))? {
        let entry = entry.map_err(|error| format!("seal staging sync: {error}"))?;
        if entry
            .file_type()
            .map_err(|error| error.to_string())?
            .is_dir()
        {
            let path = entry.path();
            sync_directory_tree(&path)?;
            directories.push(path);
        }
    }
    for directory in directories {
        sync_directory(&directory)?;
    }
    sync_directory(root)
}

pub(super) fn sync_directory(path: &Path) -> Result<(), String> {
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x02000000;
        let directory = OpenOptions::new()
            .access_mode(0)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)
            .map_err(|error| format!("directory durability handle {}: {error}", path.display()))?;
        match directory.sync_all() {
            Ok(()) => Ok(()),
            // Windows does not expose POSIX directory fsync.  A successfully
            // opened backup-semantics directory handle plus fsynced files and
            // same-volume MoveFile rename is the platform durability boundary.
            Err(error) if error.kind() == std::io::ErrorKind::PermissionDenied => Ok(()),
            Err(error) => Err(format!("directory sync {}: {error}", path.display())),
        }
    }
    #[cfg(not(windows))]
    {
        File::open(path)
            .and_then(|directory| directory.sync_all())
            .map_err(|error| format!("directory sync {}: {error}", path.display()))
    }
}

pub(super) fn write_new_seal_marker_file(
    path: &Path,
    marker: &SealTransactionMarker,
) -> Result<(), String> {
    let bytes = serde_json::to_vec(marker).map_err(|error| error.to_string())?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .map_err(|error| format!("seal transaction marker: {error}"))?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|error| format!("seal transaction marker: {error}"))
}

pub(super) fn write_immutable_seal_marker(
    directory: &Path,
    final_name: &str,
    temp_name: &str,
    marker: &SealTransactionMarker,
) -> Result<(), String> {
    let final_path = directory.join(final_name);
    let temp_path = directory.join(temp_name);
    if final_path.try_exists().unwrap_or(false) || temp_path.try_exists().unwrap_or(false) {
        return Err(format!(
            "immutable seal transaction marker already exists: {final_name}"
        ));
    }
    write_new_seal_marker_file(&temp_path, marker)?;
    std::fs::rename(&temp_path, &final_path)
        .map_err(|error| format!("seal transaction marker publish: {error}"))?;
    sync_directory(directory)
}

#[cfg(debug_assertions)]
pub(super) fn debug_corrupt_staged_table(
    root: &Path,
    manifest: &MarketDataBundleV3,
) -> Result<(), String> {
    let Ok(table_id) = std::env::var("LO2CIN4BT_TEST_CORRUPT_STAGED_TABLE") else {
        return Ok(());
    };
    let spec = flattened_tables(manifest)
        .into_iter()
        .find(|spec| spec.table_id == table_id)
        .ok_or_else(|| "test staged corruption table_id is unknown".to_string())?;
    let path = safe_bundle_path(root, &spec.path)?;
    OpenOptions::new()
        .append(true)
        .open(path)
        .and_then(|mut file| file.write_all(b"post-writer-corruption"))
        .map_err(|error| format!("test staged corruption: {error}"))
}

#[cfg(not(debug_assertions))]
pub(super) fn debug_corrupt_staged_table(
    _root: &Path,
    _manifest: &MarketDataBundleV3,
) -> Result<(), String> {
    Ok(())
}

#[cfg(debug_assertions)]
pub(super) fn debug_pause_at_seal_point(point: &str) {
    let requested = std::env::var("LO2CIN4BT_TEST_SEAL_PAUSE_POINT").ok();
    if requested.as_deref() != Some(point) {
        return;
    }
    if let Ok(raw) = std::env::var("LO2CIN4BT_TEST_SEAL_PAUSE_MS") {
        if let Ok(milliseconds) = raw.parse::<u64>() {
            std::thread::sleep(std::time::Duration::from_millis(milliseconds.min(30_000)));
        }
    }
}

#[cfg(not(debug_assertions))]
pub(super) fn debug_pause_at_seal_point(_point: &str) {}

fn replay_table(
    root: &Path,
    spec: &TableSpec,
    batch_rows: usize,
    database: &mut Connection,
    state: &mut ReplayState,
    consumer: &mut dyn MarketDataBundleV3ReplayBatchConsumer,
) -> Result<MarketDataTableReplayReport, String> {
    let path = safe_bundle_path(root, &spec.path)?;
    let file = open_preflighted_parquet(&path, spec)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let row_group_count = builder.metadata().num_row_groups();
    validate_parquet_row_group_budgets(builder.metadata().row_groups(), spec)?;
    validate_arrow_schema(builder.schema().fields(), spec)?;
    let reader = builder
        .with_batch_size(batch_rows)
        .build()
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let mut hasher = Sha256::new();
    start_logical_row_hash(&mut hasher, spec)?;
    let mut row_count = 0usize;
    let mut batch_count = 0usize;
    let mut last_order_keys: BTreeMap<String, (i64, String)> = BTreeMap::new();
    for batch in reader {
        let batch = batch.map_err(|error| format!("{}: {error}", spec.table_id))?;
        if batch.num_rows() == 0 || batch.num_rows() > batch_rows {
            return Err(format!(
                "{} produced an invalid record batch",
                spec.table_id
            ));
        }
        if batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES {
            return Err(format!(
                "{} decoded Arrow batch exceeds the 64MiB server ceiling",
                spec.table_id
            ));
        }
        validate_arrow_schema(batch.schema_ref().fields(), spec)?;
        let transaction = database.transaction().map_err(|error| error.to_string())?;
        for row in 0..batch.num_rows() {
            hash_logical_row(&mut hasher, &batch, row, spec)?;
            capture_evidence(&transaction, &batch, row, spec, &mut last_order_keys)?;
        }
        transaction.commit().map_err(|error| error.to_string())?;
        consumer.consume_validated_batch(spec, &batch)?;
        row_count += batch.num_rows();
        batch_count += 1;
        state.batches += 1;
        state.peak_batch_rows = state.peak_batch_rows.max(batch.num_rows());
    }
    if row_count != spec.row_count {
        return Err(format!(
            "{} row_count mismatch: declared {}, found {row_count}",
            spec.table_id, spec.row_count
        ));
    }
    let logical_rows_hash = format!("{:x}", hasher.finalize());
    if logical_rows_hash != spec.logical_rows_hash {
        return Err(format!(
            "{} canonical logical_rows_hash mismatch",
            spec.table_id
        ));
    }
    state.rows += row_count;
    state.row_groups += row_group_count;
    Ok(MarketDataTableReplayReport {
        table_id: spec.table_id.clone(),
        role: spec.role.clone(),
        row_count,
        row_group_count,
        batch_count,
        logical_rows_hash,
    })
}
