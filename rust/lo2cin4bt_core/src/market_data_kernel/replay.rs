use super::*;
use arrow_array::Int64Array;

/// Recheck the actual files behind one sealed cash batch snapshot.
pub(crate) fn cash_batch_source_fingerprint(
    manifest: &MarketDataBundleV3, bundle_root: &str, canceled: &dyn Fn() -> bool,
) -> Result<Vec<(String, String)>, String> {
    validate_manifest_contract(manifest)?;
    if manifest.execution_stream.account_inputs.is_some() {
        return Err("cash batch source reuse does not support account inputs".into());
    }
    let root = Path::new(bundle_root).canonicalize().map_err(|e| e.to_string())?;
    if !root.is_dir() { return Err("bundle_root must be a directory".into()); }
    let mut checkpoint = || if canceled() { Err("runtime_source_preparation_canceled".into()) } else { Ok(()) };
    let mut fingerprints = Vec::new();
    for spec in flattened_tables(manifest) {
        checkpoint()?;
        super::stock_share_units::verify_derivation_input_with_checkpoint(&root, spec, &mut checkpoint)?;
        let path = safe_bundle_path(&root, &spec.path)?;
        let digest = sha256_file_with_checkpoint(&path, &mut checkpoint)?;
        fingerprints.push((spec.path.clone(), digest));
    }
    if recompute_seal_hash(manifest)? != manifest.seal.content_hash {
        return Err("MarketDataBundle v3 canonical seal content_hash mismatch".into());
    }
    Ok(fingerprints)
}

pub(crate) fn verify_cash_batch_source_fingerprint(
    manifest: &MarketDataBundleV3, bundle_root: &str, canceled: &dyn Fn() -> bool,
    expected: &[(String, String)],
) -> Result<(), String> {
    if cash_batch_source_fingerprint(manifest, bundle_root, canceled)? != expected {
        return Err("cash batch source bytes changed".into());
    }
    Ok(())
}

pub fn replay_market_data_bundle_v3(
    input: MarketDataBundleV3ReplayInput,
) -> Result<MarketDataBundleV3ReplayReport, String> {
    let mut consumer = NoopReplayBatchConsumer;
    replay_market_data_bundle_v3_with_consumer(input, &mut consumer)
}

pub(crate) fn replay_market_data_bundle_v3_with_cancellation(
    input: MarketDataBundleV3ReplayInput, canceled: &dyn Fn() -> bool,
) -> Result<MarketDataBundleV3ReplayReport, String> {
    struct CancelConsumer<'a>(&'a dyn Fn() -> bool);
    impl MarketDataBundleV3ReplayBatchConsumer for CancelConsumer<'_> {
        fn checkpoint(&mut self) -> Result<(), String> {
            if (self.0)() { Err("canceled".into()) } else { Ok(()) }
        }
        fn consume_validated_batch(&mut self, _: &TableSpec, _: &RecordBatch) -> Result<(), String> {
            self.checkpoint()
        }
    }
    replay_market_data_bundle_v3_with_consumer(input, &mut CancelConsumer(canceled))
}

pub(super) struct ReplayScratchGuard {
    temp_root: PathBuf,
    scratch: Option<tempfile::TempDir>,
    owner_lock: Option<File>,
}

impl ReplayScratchGuard {
    #[cfg(test)]
    pub(super) fn new(temp_root: PathBuf, scratch: tempfile::TempDir, owner_lock: File) -> Self {
        Self {
            temp_root,
            scratch: Some(scratch),
            owner_lock: Some(owner_lock),
        }
    }

    pub(super) fn path(&self) -> &Path {
        self.scratch
            .as_ref()
            .expect("replay scratch directory must remain alive until drop")
            .path()
    }
}

impl Drop for ReplayScratchGuard {
    fn drop(&mut self) {
        // Serialize teardown with `recover_stale_scratch_locked` and drop
        // `TempDir` inside the scratch global lock so concurrent Windows
        // replays never race on `owner.lock` / `owner.marker`.
        let global_lock = lock_scratch_global(&self.temp_root).ok();
        if let Some(scratch) = self.scratch.as_ref() {
            for name in ["owner.marker", "evidence.sqlite3"] {
                std::fs::remove_file(scratch.path().join(name)).ok();
            }
        }
        if let Some(lock) = self.owner_lock.take() {
            FileExt::unlock(&lock).ok();
            drop(lock);
        }
        drop(self.scratch.take());
        if let Some(global_lock) = global_lock {
            let _ = unlock_scratch_global(global_lock);
        }
    }
}

pub(crate) fn replay_market_data_bundle_v3_with_consumer(
    input: MarketDataBundleV3ReplayInput,
    consumer: &mut dyn MarketDataBundleV3ReplayBatchConsumer,
) -> Result<MarketDataBundleV3ReplayReport, String> {
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err(format!("batch_rows must be within 1..={MAX_BATCH_ROWS}"));
    }
    validate_manifest_contract(&input.manifest)?;
    consumer.checkpoint()?;
    let root = Path::new(&input.bundle_root)
        .canonicalize()
        .map_err(|error| format!("bundle_root cannot be resolved: {error}"))?;
    if !root.is_dir() {
        return Err("bundle_root must be a directory".to_string());
    }
    if let Some(desc) = &input.manifest.execution_stream.account_inputs {
        consumer.checkpoint()?;
        crate::perpetual_account_data::validate_artifact(&root, desc, &input.manifest.execution_stream.symbols)?;
        consumer.checkpoint()?;
    }

    let canonical_specs = flattened_tables(&input.manifest);
    for spec in &canonical_specs {
        consumer.checkpoint()?;
        super::stock_share_units::verify_derivation_input_with_checkpoint(&root, spec, &mut || consumer.checkpoint())?;
    }
    let declared_rows = canonical_specs.iter().try_fold(0_usize, |sum, spec| {
        sum.checked_add(spec.row_count)
            .ok_or_else(|| "scratch_resource_limit: declared row count overflows".to_string())
    })?;
    let scratch_pages = evidence_scratch_page_budget(declared_rows)?;
    let temp_root = std::env::temp_dir()
        .canonicalize()
        .map_err(|error| format!("scratch base cannot be resolved: {error}"))?;
    let (stale_scratch_recovered, scratch, owner_lock) = {
        let global_lock = lock_scratch_global(&temp_root)?;
        let setup = (|| -> Result<(usize, tempfile::TempDir, File), String> {
            let stale_scratch_recovered = recover_stale_scratch_locked(&temp_root)?;
            let scratch = TempDirBuilder::new()
                .prefix(SCRATCH_PREFIX)
                .tempdir_in(&temp_root)
                .map_err(|error| format!("scratch directory: {error}"))?;
            let owner_token = new_scratch_owner_token(&input.manifest.bundle_id)?;
            let owner_lock_path = scratch.path().join("owner.lock");
            let owner_lock = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&owner_lock_path)
                .map_err(|error| format!("scratch owner lock: {error}"))?;
            owner_lock
                .lock_exclusive()
                .map_err(|error| format!("scratch owner lock: {error}"))?;
            let marker_path = scratch.path().join("owner.marker");
            let mut marker = OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&marker_path)
                .map_err(|error| format!("scratch owner marker: {error}"))?;
            let marker_payload = serde_json::to_vec(&ScratchOwnerMarker {
                schema_version: SCRATCH_MARKER_SCHEMA.to_string(),
                cleanup_authority: SCRATCH_CLEANUP_AUTHORITY.to_string(),
                owner_token,
                bundle_id: input.manifest.bundle_id.clone(),
            })
            .map_err(|error| format!("scratch owner marker: {error}"))?;
            marker
                .write_all(&marker_payload)
                .map_err(|error| format!("scratch owner marker: {error}"))?;
            marker
                .sync_all()
                .map_err(|error| format!("scratch owner marker: {error}"))?;
            drop(marker);
            Ok((stale_scratch_recovered, scratch, owner_lock))
        })();
        let unlock_result = unlock_scratch_global(global_lock);
        match (setup, unlock_result) {
            (Ok(parts), Ok(())) => parts,
            (Err(error), _) => return Err(error),
            (Ok(_), Err(error)) => return Err(error),
        }
    };
    let scratch_guard = ReplayScratchGuard {
        temp_root,
        scratch: Some(scratch),
        owner_lock: Some(owner_lock),
    };
    let database_path = scratch_guard.path().join("evidence.sqlite3");
    let mut database = Connection::open(&database_path).map_err(|error| error.to_string())?;
    prepare_evidence_database(&database, scratch_pages)?;
    eprintln!("[market-data replay] scratch disk quota={} bytes; declared_rows={declared_rows}", scratch_pages * SQLITE_PAGE_SIZE);
    let mut state = ReplayState::default();
    let mut replay_order: Vec<usize> = (0..canonical_specs.len()).collect();
    replay_order.sort_by_key(|index| match canonical_specs[*index].role.as_str() {
        "execution_rows" => 0,
        "stock_basis_action_evidence_v1" | "stock_basis_action_evidence_v2" => 1,
        "cash_execution_evidence" | "cash_execution_evidence_v2" | "cash_execution_evidence_v3" => if input.manifest.tables.stock_basis_action_evidence.is_some() { 2 } else { 1 },
        "session_windows" => 2,
        "cash_open_quote_evidence_v1" => 3,
        _ => 4,
    });
    eprintln!(
        "[cash-replay diagnostic] table order: {:?}",
        replay_order
            .iter()
            .map(|index| (
                canonical_specs[*index].table_id.as_str(),
                canonical_specs[*index].role.as_str()
            ))
            .collect::<Vec<_>>()
    );
    let mut reports_by_index: Vec<Option<MarketDataTableReplayReport>> =
        (0..canonical_specs.len()).map(|_| None).collect();
    for index in replay_order {
        reports_by_index[index] = Some(replay_table(
            &root,
            canonical_specs[index],
            input.batch_rows,
            &mut database,
            &mut state,
            consumer,
        )?);
    }
    let reports: Vec<MarketDataTableReplayReport> = reports_by_index
        .into_iter()
        .map(|report| report.expect("replay report must be populated"))
        .collect();
    consumer.checkpoint()?;
    consumer.phase_progress("raw_stream_bindings", "started")?;
    validate_raw_stream_bindings(&input.manifest, &database)?;
    consumer.phase_progress("raw_stream_bindings", "completed")?;
    consumer.checkpoint()?;
    consumer.phase_progress("account_input_window", "started")?;
    validate_account_input_window(&input.manifest, &database)?;
    consumer.phase_progress("account_input_window", "completed")?;
    consumer.checkpoint()?;
    consumer.phase_progress("cash_execution_v2_bindings", "started")?;
    validate_cash_execution_v2_bindings(&input.manifest, &database)?;
    consumer.phase_progress("cash_execution_v2_bindings", "completed")?;
    consumer.checkpoint()?;
    consumer.phase_progress("cash_open_quote_bindings", "started")?;
    validate_cash_open_quote_bindings(&input.manifest, &database)?;
    consumer.phase_progress("cash_open_quote_bindings", "completed")?;
    consumer.checkpoint()?;
    consumer.phase_progress("recomputed_eligibility", "started")?;
    validate_recomputed_eligibility(&input.manifest, &database)?;
    consumer.phase_progress("recomputed_eligibility", "completed")?;
    let scratch_peak_bytes = database_path.metadata().map(|item| item.len()).unwrap_or(0);
    let content_hash = recompute_seal_hash(&input.manifest)?;
    if content_hash != input.manifest.seal.content_hash {
        return Err("MarketDataBundle v3 canonical seal content_hash mismatch".to_string());
    }
    let bundle_id = format!("mdbv3-sha256-{content_hash}");
    if input.manifest.bundle_id != bundle_id {
        return Err("MarketDataBundle v3 bundle_id does not match the full seal hash".to_string());
    }

    consumer.checkpoint()?;
    Ok(MarketDataBundleV3ReplayReport {
        status: "pass".to_string(),
        policy: "non_circular_recompute".to_string(),
        schema_version: input.manifest.schema_version,
        bundle_id,
        content_hash: content_hash.clone(),
        seal_state: input.manifest.seal.state,
        sealed_identity: content_hash,
        aggregation_route: "shared_rust_bar_aggregation_or_direct_source".to_string(),
        table_count: reports.len(),
        row_count: state.rows,
        batch_count: state.batches,
        row_group_count: state.row_groups,
        peak_batch_rows: state.peak_batch_rows,
        scratch_peak_bytes,
        stale_scratch_recovered,
        tables: reports,
    })
}

pub(super) fn replay_table(
    root: &Path,
    spec: &TableSpec,
    batch_rows: usize,
    database: &mut Connection,
    state: &mut ReplayState,
    consumer: &mut dyn MarketDataBundleV3ReplayBatchConsumer,
) -> Result<MarketDataTableReplayReport, String> {
    consumer.checkpoint()?;
    let path = safe_bundle_path(root, &spec.path)?;
    let file = open_preflighted_parquet(&path, spec)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let row_group_count = builder.metadata().num_row_groups();
    validate_parquet_row_group_budgets(builder.metadata().row_groups(), spec)?;
    validate_arrow_schema(builder.schema().fields(), spec)?;
    let mut reader = builder
        .with_batch_size(batch_rows)
        .build()
        .map_err(|error| format!("{}: {error}", spec.table_id))?;
    let mut hasher = Sha256::new();
    start_logical_row_hash(&mut hasher, spec)?;
    let mut row_count = 0usize;
    let mut batch_count = 0usize;
    let mut last_order_keys: BTreeMap<String, (i64, String)> = BTreeMap::new();
    loop {
        consumer.checkpoint()?;
        let Some(batch) = reader.next() else { break; };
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

pub(super) fn validate_account_input_window(manifest: &MarketDataBundleV3, database: &Connection) -> Result<(), String> {
    let Some(desc) = &manifest.execution_stream.account_inputs else { return Ok(()); };
    let bar = &manifest.execution_stream.bar_spec;
    let unit_ms: i64 = match bar.unit.as_str() {
        "minute" => 60_000, "hour" => 3_600_000, "day" => 86_400_000,
        _ => return Err("account_inputs requires fixed minute/hour/day execution bars".into()),
    };
    let overflow = || "account_inputs execution window overflow".to_string();
    let step = i64::try_from(bar.step).ok().and_then(|n| n.checked_mul(unit_ms)).filter(|n|*n>0).ok_or_else(overflow)?;
    if (desc.end_exclusive_ms-desc.start_ms)%step != 0 { return Err("account_inputs execution window alignment mismatch".into()); }
    let expected = (desc.end_exclusive_ms-desc.start_ms)/step;
    let first = desc.start_ms.checked_add(step).and_then(|n|n.checked_mul(1_000_000)).ok_or_else(overflow)?;
    let last = desc.end_exclusive_ms.checked_mul(1_000_000).ok_or_else(overflow)?;
    let step_ns = step.checked_mul(1_000_000).ok_or_else(overflow)?;
    for symbol in &manifest.execution_stream.symbols {
        let (count, distinct, min, max, off_grid): (i64, i64, Option<i64>, Option<i64>, Option<i64>) = database.query_row(
            "SELECT COUNT(*), COUNT(DISTINCT event_ns), MIN(event_ns), MAX(event_ns), SUM(CASE WHEN (event_ns-?3)%?4 != 0 THEN 1 ELSE 0 END) FROM execution_rows WHERE stream_id=?1 AND symbol=?2",
            params![manifest.execution_stream.stream_id, symbol, first, step_ns],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?)),
        ).map_err(|e|format!("account_inputs execution coverage: {e}"))?;
        if count!=expected || distinct!=expected || min!=Some(first) || max!=Some(last) || off_grid!=Some(0) {
            return Err("account_inputs window does not match execution coverage".into());
        }
    }
    Ok(())
}

pub(super) const NEXT_EXECUTION_SEQUENCE_QUERY: &str =
    "SELECT COALESCE(MAX(sequence), -1) + 1 FROM execution_rows WHERE stream_id=?1 AND symbol=?2";

pub(super) fn capture_evidence(
    database: &Connection,
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    last_order_keys: &mut BTreeMap<String, (i64, String)>,
) -> Result<(), String> {
    match spec.role.as_str() {
        "execution_rows" => {
            let source_row_id = required_string(batch, row, spec, "source_row_id")?;
            let stream_id = required_string(batch, row, spec, "execution_stream_id")?;
            let symbol = required_string(batch, row, spec, "symbol")?;
            let session = required_string(batch, row, spec, "session_label")?;
            insert_unique_row_id(database, &spec.table_id, source_row_id)?;
            let event = required_timestamp(batch, row, spec, "event_timestamp")?;
            let available = required_timestamp(batch, row, spec, "available_timestamp")?;
            validate_scoped_order(
                last_order_keys,
                format!("execution:{stream_id}:{symbol}"),
                event,
                source_row_id,
                &spec.table_id,
            )?;
            if available < event {
                return Err(format!("{} availability precedes event", spec.table_id));
            }
            let open = required_float(batch, row, spec, "open")?;
            let high = required_float(batch, row, spec, "high")?;
            let low = required_float(batch, row, spec, "low")?;
            let close = required_float(batch, row, spec, "close")?;
            let volume = required_float(batch, row, spec, "volume")?;
            if open <= 0.0
                || high <= 0.0
                || low <= 0.0
                || close <= 0.0
                || volume < 0.0
                || ohlcv_less_than(high, open)
                || ohlcv_less_than(high, close)
                || ohlcv_less_than(open, low)
                || ohlcv_less_than(close, low)
                || ohlcv_less_than(high, low)
            {
                return Err(format!(
                    "{} contains an invalid OHLC envelope",
                    spec.table_id
                ));
            }
            let sequence: i64 = database
                .prepare_cached(NEXT_EXECUTION_SEQUENCE_QUERY)
                .and_then(|mut statement| statement.query_row(params![stream_id, symbol], |value| value.get(0)))
                .map_err(|error| format!("{} sequence ordinal: {error}", spec.table_id))?;
            database
                .prepare_cached("INSERT INTO execution_rows(source_row_id, stream_id, symbol, session_label, event_ns, available_ns, sequence, open_price, close_price, volume) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)")
                .and_then(|mut statement| statement.execute(params![source_row_id, stream_id, symbol, session, event, available, sequence, open, close, volume]))
                .map_err(|error| evidence_sqlite_error(error, &format!("{} duplicate execution evidence", spec.table_id)))?;
        }
        "stock_basis_action_evidence_v1" | "stock_basis_action_evidence_v2" => {
            database.execute_batch("CREATE TABLE IF NOT EXISTS stock_basis_rows(source_row_id TEXT PRIMARY KEY, symbol TEXT NOT NULL, session_label TEXT NOT NULL, raw_open REAL NOT NULL, raw_close REAL NOT NULL) STRICT, WITHOUT ROWID;").map_err(|e|e.to_string())?;
            let id=required_string(batch,row,spec,"source_row_id")?;
            let symbol=required_string(batch,row,spec,"symbol")?;
            let session=required_string(batch,row,spec,"session_label")?;
            let scope=required_string(batch,row,spec,"evidence_scope")?;
            let open=required_float(batch,row,spec,"quote_open")?;
            let close=required_float(batch,row,spec,"quote_close")?;
            let basis=required_string(batch,row,spec,"source_basis")?;
            let restoring=spec.stock_price_basis_policy.as_ref().is_some_and(super::stock_share_units::restores);
            let split=required_float(batch,row,spec,"stock_splits")?;
            if !matches!(basis,"provider_split_adjusted"|"raw_tradable") || (basis=="provider_split_adjusted" && split!=0.0 && !restoring) || split<0.0 || open<=0.0 || close<=0.0 {return Err("stock basis identity/price guard rejected".into());}
            if restoring {
                let policy=spec.stock_price_basis_policy.as_ref().unwrap();super::stock_share_units::validate_policy(policy)?;
                if required_string(batch,row,spec,"basis_asof")? != policy["basis_asof"].as_str().ok_or("stock restoration asof missing")? {return Err("stock restoration asof differs".into());}
                database.execute_batch("CREATE TABLE IF NOT EXISTS stock_share_events(symbol TEXT NOT NULL,session_label TEXT NOT NULL,split_ratio REAL NOT NULL,basis_asof TEXT NOT NULL,PRIMARY KEY(symbol,session_label)) STRICT, WITHOUT ROWID;").map_err(|e|e.to_string())?;
                if split!=0.0 {database.execute("INSERT INTO stock_share_events VALUES(?1,?2,?3,?4)",params![symbol,session,split,required_string(batch,row,spec,"basis_asof")?]).map_err(|e|e.to_string())?;}
            }
            if scope=="execution_parent" {
                let parent:Option<(String,String,f64,f64,f64)>=database.query_row("SELECT symbol,session_label,open_price,close_price,volume FROM execution_rows WHERE source_row_id=?1",params![id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?,r.get(4)?))).optional().map_err(|e|e.to_string())?;
                let Some((ps,session_parent,po,pc,pv))=parent else {return Err("stock execution parent missing".into());};
                let adj=batch.column_by_name("adj_close").and_then(|a|a.as_any().downcast_ref::<Float64Array>()).and_then(|a|if a.is_null(row){None}else{Some(a.value(row))});
                let raw_match=po.to_bits()==open.to_bits() && pc.to_bits()==close.to_bits();
                let adjusted_match=adj.is_some_and(|adj|po.to_bits()==(open*(adj/close)).to_bits() && pc.to_bits()==adj.to_bits());
                if ps!=symbol || session_parent!=session || !(raw_match||adjusted_match) || pv.to_bits()!=required_float(batch,row,spec,"quote_volume")?.to_bits() {return Err("stock decision projection differs from provider evidence".into());}
                database.execute("INSERT INTO stock_basis_rows VALUES(?1,?2,?3,?4,?5)",params![id,symbol,session,open,close]).map_err(|e|e.to_string())?;
            } else if scope!="basis_tail" {return Err("invalid stock evidence scope".into());}
        }
        "cash_execution_evidence" | "cash_execution_evidence_v2" | "cash_execution_evidence_v3" => {
            let v2 = spec.role == "cash_execution_evidence_v2";
            let v3 = spec.role == "cash_execution_evidence_v3";
            database
                .execute_batch("CREATE TABLE IF NOT EXISTS cash_execution_evidence(source_row_id TEXT COLLATE BINARY NOT NULL PRIMARY KEY, stream_id TEXT COLLATE BINARY NOT NULL, symbol TEXT COLLATE BINARY NOT NULL, instrument_id TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, event_ns INTEGER NOT NULL, available_ns INTEGER NOT NULL, raw_price_atoms TEXT COLLATE BINARY, open_price_atoms TEXT COLLATE BINARY, close_price_atoms TEXT COLLATE BINARY, capacity_atoms TEXT COLLATE BINARY NOT NULL, capacity_completed_ns INTEGER NOT NULL, capacity_source_row_id TEXT COLLATE BINARY NOT NULL, capacity_source_identity TEXT COLLATE BINARY NOT NULL, settlement_currency TEXT COLLATE BINARY NOT NULL) STRICT, WITHOUT ROWID;")
                .map_err(|error| format!("{} cash evidence table: {error}", spec.table_id))?;
            let source_row_id = required_string(batch, row, spec, "source_row_id")?;
            let stream_id = required_string(batch, row, spec, "stream_id")?;
            let symbol = required_string(batch, row, spec, "symbol")?;
            let instrument_id = required_string(batch, row, spec, "instrument_id")?;
            let session = required_string(batch, row, spec, "session_label")?;
            let event = required_timestamp(batch, row, spec, "event_timestamp")?;
            let available = required_timestamp(batch, row, spec, "available_timestamp")?;
            let capacity_completed = required_timestamp(batch, row, spec, "capacity_completed_at")?;
            let cash_scope = format!("cash:{stream_id}:{instrument_id}");
            if v2 {
                if last_order_keys
                    .get(&cash_scope)
                    .is_some_and(|(previous, _)| *previous >= event)
                {
                    return Err(format!(
                        "{} parent event timestamps must be unique and strictly increasing",
                        spec.table_id
                    ));
                }
                last_order_keys.insert(cash_scope, (event, source_row_id.to_string()));
            } else {
                validate_scoped_order(
                    last_order_keys,
                    cash_scope,
                    event,
                    source_row_id,
                    &spec.table_id,
                )?;
            }
            if available < event {
                return Err(format!("{} availability precedes event", spec.table_id));
            }
            let raw_price_atoms = if v2 || v3 {
                None
            } else {
                Some(required_atom_i128(batch, row, spec, "raw_price_atoms")?)
            };
            let open_price_atoms = if v2 || v3 {
                Some(required_atom_i128(batch, row, spec, "open_price_atoms")?)
            } else {
                None
            };
            let close_price_atoms = if v2 || v3 {
                Some(required_atom_i128(batch, row, spec, "close_price_atoms")?)
            } else {
                None
            };
            let capacity_atoms = required_atom_i128(batch, row, spec, "capacity_atoms")?;
            let price_scale = required_i64_value(batch, row, spec, "price_scale")?;
            let price_increment = required_i64_value(batch, row, spec, "price_increment")?;
            let quantity_scale = required_i64_value(batch, row, spec, "quantity_scale")?;
            let quantity_increment = required_i64_value(batch, row, spec, "quantity_increment")?;
            let money_scale = required_i64_value(batch, row, spec, "money_scale")?;
            let money_increment = required_i64_value(batch, row, spec, "money_increment")?;
            let price_field = if v2 || v3 {
                None
            } else {
                Some(required_string(batch, row, spec, "price_field")?)
            };
            let raw_price_source = required_string(batch, row, spec, "raw_price_source_identity")?;
            let price_basis = required_string(batch, row, spec, "price_basis")?;
            let corporate_action_status =
                required_string(batch, row, spec, "corporate_action_status")?;
            let capacity_source_row_id =
                required_string(batch, row, spec, "capacity_source_row_id")?;
            let capacity_source = required_string(batch, row, spec, "capacity_source_identity")?;
            let currency = required_string(batch, row, spec, "settlement_currency")?;
            let currency_source = required_string(batch, row, spec, "currency_source_identity")?;
            let v3_source = if v3 {
                Some((
                    required_string(batch, row, spec, "open_source_f64_bits")?,
                    required_string(batch, row, spec, "close_source_f64_bits")?,
                    required_string(batch, row, spec, "open_source_precision")?,
                    required_string(batch, row, spec, "close_source_precision")?,
                    required_string(batch, row, spec, "open_normalization_method")?,
                    required_string(batch, row, spec, "close_normalization_method")?,
                ))
            } else {
                None
            };
            if raw_price_atoms.is_some_and(|atoms| atoms < 0)
                || open_price_atoms.is_some_and(|atoms| atoms <= 0 || atoms % i128::from(price_increment) != 0)
                || close_price_atoms.is_some_and(|atoms| atoms <= 0 || atoms % i128::from(price_increment) != 0)
                || capacity_atoms < 0
                || price_scale < 0
                || quantity_scale < 0
                || money_scale < 0
                || price_increment <= 0
                || quantity_increment <= 0
                || money_increment <= 0
                || raw_price_atoms.is_some_and(|atoms| atoms % i128::from(price_increment) != 0)
                || capacity_atoms % i128::from(quantity_increment) != 0
                || price_field.as_ref().is_some_and(|field| field.is_empty())
                || raw_price_source.is_empty()
                || capacity_source.is_empty()
                || currency.is_empty()
                || currency_source.is_empty()
                || price_basis != "raw_tradable"
                || !matches!(corporate_action_status, "none" | "stock_basis_action_evidence")
            {
                return Err(format!(
                    "{} cash evidence precision or provenance is invalid",
                    spec.table_id
                ));
            }
            type ExecutionBindingRow = (String, String, String, i64, i64, i64, f64, f64);

            let execution_binding: Option<ExecutionBindingRow> = database
                .query_row(
                    "SELECT stream_id, symbol, session_label, event_ns, available_ns, sequence, open_price, close_price FROM execution_rows WHERE source_row_id=?1",
                    params![source_row_id],
                    |value| Ok((value.get(0)?, value.get(1)?, value.get(2)?, value.get(3)?, value.get(4)?, value.get(5)?, value.get(6)?, value.get(7)?)),
                )
                .optional()
                .map_err(|error| format!("{} execution join: {error}", spec.table_id))?;
            let Some((
                execution_stream,
                execution_symbol,
                execution_session,
                execution_event,
                execution_available,
                _execution_sequence,
                execution_open,
                execution_close,
            )) = execution_binding
            else {
                return Err(format!(
                    "{} source row is not present in execution_rows",
                    spec.table_id
                ));
            };
            let (execution_open, execution_close) = if corporate_action_status == "stock_basis_action_evidence" {
                let raw:Option<(String,String,f64,f64)>=database.query_row("SELECT symbol,session_label,raw_open,raw_close FROM stock_basis_rows WHERE source_row_id=?1",params![source_row_id],|r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))).optional().map_err(|e|format!("stock cash source join: {e}"))?;
                let Some((stock_symbol,stock_session,open,close))=raw else {return Err("stock cash evidence requires verified stock parent".into());};
                if stock_symbol!=symbol || stock_session!=session {return Err("stock cash identity mismatch".into());}
                (open,close)
            } else { (execution_open,execution_close) };
            let restoration=spec.stock_price_basis_policy.as_ref().filter(|policy|super::stock_share_units::restores(policy));
            let restored_price_match = if let Some(policy)=restoration {
                let factor=super::stock_share_units::database_factor(database,symbol,session,policy)?;
                let Some(source)=v3_source else {return Err("restored source requires float-bit evidence".into());};
                u64::from_str_radix(source.0,16).ok()==Some(execution_open.to_bits())
                    && u64::from_str_radix(source.1,16).ok()==Some(execution_close.to_bits())
                    && source.4==super::stock_share_units::NORMALIZATION && source.5==super::stock_share_units::NORMALIZATION
                    && Some(open_price_atoms.unwrap())==super::stock_share_units::price_atoms(execution_open,factor,price_scale,price_increment).ok().map(i128::from)
                    && Some(close_price_atoms.unwrap())==super::stock_share_units::price_atoms(execution_close,factor,price_scale,price_increment).ok().map(i128::from)
            } else {true};
            if execution_stream != stream_id
                || execution_symbol != symbol
                || execution_session != session
                || execution_event != event
                || execution_available != available
                || (v2
                    && (!cash_atoms_match_parent(open_price_atoms.unwrap(), price_scale, execution_open)
                        || !cash_atoms_match_parent(close_price_atoms.unwrap(), price_scale, execution_close)))
                || !restored_price_match
                || (v3 && restoration.is_none()
                    && !cash_v3_prices_match_parent(
                        v3_source.expect("v3 evidence source fields"),
                        open_price_atoms.unwrap(),
                        close_price_atoms.unwrap(),
                        price_scale,
                        price_increment,
                        execution_open,
                        execution_close,
                    ))
            {
                return Err(format!(
                    "{} execution join identity is inconsistent",
                    spec.table_id
                ));
            }
            if capacity_source_row_id == source_row_id {
                if capacity_atoms != 0 || capacity_completed != event {
                    return Err(format!("{} self-capacity row is invalid", spec.table_id));
                }
                let prior_rows: i64 = database
                    .query_row(
                        "SELECT COUNT(*) FROM cash_execution_evidence WHERE stream_id=?1 AND instrument_id=?2",
                        params![stream_id, instrument_id],
                        |value| value.get(0),
                    )
                    .map_err(|error| format!("{} self-capacity order: {error}", spec.table_id))?;
                if prior_rows != 0 {
                    return Err(format!(
                        "{} self-capacity sentinel is only valid on the first ordered row",
                        spec.table_id
                    ));
                }
            } else {
                if capacity_completed >= event {
                    return Err(format!("{} capacity is not strictly prior", spec.table_id));
                }
                if v2 || v3 {
                    let prior_capacity: Option<(i64, String, String, i64, f64, String, String)> = database
                        .query_row(
                            "SELECT e.event_ns, e.stream_id, e.symbol, e.available_ns, e.volume, c.instrument_id, c.capacity_source_identity FROM execution_rows e JOIN cash_execution_evidence c ON c.source_row_id=e.source_row_id WHERE e.source_row_id=?1",
                            params![capacity_source_row_id],
                            |value| Ok((value.get(0)?, value.get(1)?, value.get(2)?, value.get(3)?, value.get(4)?, value.get(5)?, value.get(6)?)),
                        )
                        .optional()
                        .map_err(|error| format!("{} capacity parent join: {error}", spec.table_id))?;
                    let Some((prior_event, prior_stream, prior_symbol, prior_available, prior_volume, prior_instrument, prior_source_identity)) = prior_capacity else {
                        return Err(format!("{} capacity source row is missing or late", spec.table_id));
                    };
                    if prior_event != capacity_completed
                        || prior_event >= event
                        || prior_available > event
                        || prior_stream != stream_id
                        || prior_symbol != symbol
                        || prior_instrument != instrument_id
                        || prior_source_identity != capacity_source
                        || if let Some(policy)=restoration {
                            let factor=super::stock_share_units::database_factor(database,symbol,session,policy)?;
                            Some(capacity_atoms)!=super::stock_share_units::capacity_atoms(prior_volume,factor,quantity_scale,quantity_increment).ok().map(i128::from)
                        } else {!cash_capacity_matches_parent(capacity_atoms, quantity_scale, quantity_increment, prior_volume)}
                    {
                        return Err(format!(
                            "{} capacity lineage must match a strictly earlier completed parent bar",
                            spec.table_id
                        ));
                    }
                } else {
                    let prior_capacity: Option<i64> = database
                        .query_row(
                            "SELECT event_ns FROM cash_execution_evidence WHERE source_row_id=?1",
                            params![capacity_source_row_id],
                            |value| value.get(0),
                        )
                        .optional()
                        .map_err(|error| format!("{} capacity join: {error}", spec.table_id))?;
                    if prior_capacity.is_none() {
                        return Err(format!(
                            "{} capacity source row is missing or late",
                            spec.table_id
                        ));
                    }
                }
            }
            database
                .prepare_cached("INSERT INTO cash_execution_evidence(source_row_id, stream_id, symbol, instrument_id, session_label, event_ns, available_ns, raw_price_atoms, open_price_atoms, close_price_atoms, capacity_atoms, capacity_completed_ns, capacity_source_row_id, capacity_source_identity, settlement_currency) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15)")
                .and_then(|mut statement| statement.execute(params![source_row_id, stream_id, symbol, instrument_id, session, event, available, raw_price_atoms.map(|value| value.to_string()), open_price_atoms.map(|value| value.to_string()), close_price_atoms.map(|value| value.to_string()), capacity_atoms.to_string(), capacity_completed, capacity_source_row_id, capacity_source, currency]))
                .map_err(|error| format!("{} duplicate cash evidence: {error}", spec.table_id))?;
        }
        "cash_open_quote_evidence_v1" => {
            database
                .execute_batch("CREATE TABLE IF NOT EXISTS cash_open_quote_evidence(quote_row_id TEXT COLLATE BINARY NOT NULL PRIMARY KEY, execution_source_row_id TEXT COLLATE BINARY NOT NULL, stream_id TEXT COLLATE BINARY NOT NULL, symbol TEXT COLLATE BINARY NOT NULL, instrument_id TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, event_ns INTEGER NOT NULL, available_ns INTEGER NOT NULL, sequence INTEGER NOT NULL, raw_price_atoms TEXT COLLATE BINARY NOT NULL, price_scale INTEGER NOT NULL, price_increment INTEGER NOT NULL, price_field TEXT COLLATE BINARY NOT NULL, raw_price_source_identity TEXT COLLATE BINARY NOT NULL, price_basis TEXT COLLATE BINARY NOT NULL, corporate_action_status TEXT COLLATE BINARY NOT NULL, UNIQUE(stream_id, instrument_id, event_ns, sequence)) STRICT, WITHOUT ROWID;")
                .map_err(|error| format!("{} quote evidence table: {error}", spec.table_id))?;
            let quote_row_id = required_string(batch, row, spec, "quote_row_id")?;
            let execution_source_row_id =
                required_string(batch, row, spec, "execution_source_row_id")?;
            let stream_id = required_string(batch, row, spec, "stream_id")?;
            let symbol = required_string(batch, row, spec, "symbol")?;
            let instrument_id = required_string(batch, row, spec, "instrument_id")?;
            let session = required_string(batch, row, spec, "session_label")?;
            let event = required_timestamp(batch, row, spec, "quote_event_timestamp")?;
            let available = required_timestamp(batch, row, spec, "quote_available_timestamp")?;
            let sequence = required_i64_value(batch, row, spec, "external_execution_sequence")?;
            let raw_price_atoms = required_atom_i128(batch, row, spec, "raw_price_atoms")?;
            let price_scale = required_i64_value(batch, row, spec, "price_scale")?;
            let price_increment = required_i64_value(batch, row, spec, "price_increment")?;
            let price_field = required_string(batch, row, spec, "price_field")?;
            let raw_price_source_identity =
                required_string(batch, row, spec, "raw_price_source_identity")?;
            let price_basis = required_string(batch, row, spec, "price_basis")?;
            let corporate_action_status =
                required_string(batch, row, spec, "corporate_action_status")?;
            validate_scoped_order(
                last_order_keys,
                format!("cash_open_quote:{stream_id}:{instrument_id}"),
                event,
                quote_row_id,
                &spec.table_id,
            )?;
            if quote_row_id.is_empty()
                || execution_source_row_id.is_empty()
                || stream_id.is_empty()
                || symbol.is_empty()
                || instrument_id.is_empty()
                || session.is_empty()
                || sequence < 0
                || available != event
                || raw_price_atoms <= 0
                || price_scale < 0
                || price_increment <= 0
                || raw_price_atoms % i128::from(price_increment) != 0
                || price_field != "open"
                || raw_price_source_identity.trim().is_empty()
                || price_basis != "raw_tradable"
                || corporate_action_status != "none"
            {
                return Err(format!("{} quote timing, price, or provenance is invalid", spec.table_id));
            }
            database
                .prepare_cached("INSERT INTO cash_open_quote_evidence(quote_row_id, execution_source_row_id, stream_id, symbol, instrument_id, session_label, event_ns, available_ns, sequence, raw_price_atoms, price_scale, price_increment, price_field, raw_price_source_identity, price_basis, corporate_action_status) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16)")
                .and_then(|mut statement| statement.execute(params![quote_row_id, execution_source_row_id, stream_id, symbol, instrument_id, session, event, available, sequence, raw_price_atoms.to_string(), price_scale, price_increment, price_field, raw_price_source_identity, price_basis, corporate_action_status]))
                .map_err(|error| format!("{} duplicate quote evidence: {error}", spec.table_id))?;
        }
        "reference_rows" => {
            let feature_id = required_string(batch, row, spec, "feature_id")?;
            let symbol = required_string(batch, row, spec, "symbol")?;
            let expected_feature_id = spec
                .table_id
                .strip_prefix("reference_rows.")
                .ok_or_else(|| format!("{} reference table identity is invalid", spec.table_id))?;
            if feature_id != expected_feature_id {
                return Err(format!("{} feature_id binding is invalid", spec.table_id));
            }
            let source_row_id = required_string(batch, row, spec, "source_row_id")?;
            insert_unique_row_id(database, &spec.table_id, source_row_id)?;
            let session = required_string(batch, row, spec, "source_session_label")?;
            let event = required_timestamp(batch, row, spec, "event_timestamp")?;
            let available = required_timestamp(batch, row, spec, "available_timestamp")?;
            validate_scoped_order(
                last_order_keys,
                format!("reference:{feature_id}:{symbol}"),
                event,
                source_row_id,
                &spec.table_id,
            )?;
            if available < event {
                return Err(format!("{} availability precedes event", spec.table_id));
            }
            let _value = required_float(batch, row, spec, "value")?;
            database
                .prepare_cached("INSERT INTO reference_rows(feature_id, symbol, session_label, source_row_id, event_ns, available_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6)")
                .and_then(|mut statement| statement.execute(params![feature_id, symbol, session, source_row_id, event, available]))
                .map_err(|error| format!("{} duplicate reference evidence: {error}", spec.table_id))?;
        }
        "session_windows" => {
            let calendar_id = required_string(batch, row, spec, "calendar_id")?;
            let session = required_string(batch, row, spec, "session_label")?;
            let open = required_timestamp(batch, row, spec, "open_timestamp")?;
            let close = required_timestamp(batch, row, spec, "close_timestamp")?;
            if calendar_id == "XBSP" {
                crate::static_exchange_calendars::xbsp::validate_session(
                    session, open, close, required_string(batch, row, spec, "session_kind")?,
                    last_order_keys.get("session:XBSP").map(|(_, label)| label.as_str()),
                )?;
            }
            validate_scoped_order(
                last_order_keys,
                format!("session:{calendar_id}"),
                open,
                session,
                &spec.table_id,
            )?;
            if close <= open || spec.table_id != format!("session_windows.{calendar_id}") {
                return Err(format!(
                    "{} contains invalid session evidence",
                    spec.table_id
                ));
            }
            database
                .prepare_cached("INSERT INTO sessions(calendar_id, session_label, open_ns, close_ns) VALUES (?1, ?2, ?3, ?4)")
                .and_then(|mut statement| statement.execute(params![calendar_id, session, open, close]))
                .map_err(|error| format!("{} duplicate session evidence: {error}", spec.table_id))?;
        }
        "eligibility_mapping" => {
            let feature_id = required_string(batch, row, spec, "feature_id")?;
            let source_row_id = required_string(batch, row, spec, "source_row_id")?;
            let session = required_string(batch, row, spec, "source_session_label")?;
            session_sort_key(session)?;
            let destination_session_label =
                optional_string(batch, row, spec, "destination_session_label")?;
            let mapping_session = destination_session_label.as_deref().unwrap_or(session);
            let mapping_order = format!("{feature_id}\u{1f}{mapping_session}\u{1f}{source_row_id}");
            validate_scoped_order(
                last_order_keys,
                format!("eligibility:{feature_id}"),
                0,
                &mapping_order,
                &spec.table_id,
            )?;
            let eligible = required_bool(batch, row, spec, "eligible")?;
            let order_cutoff_timestamp =
                optional_timestamp(batch, row, spec, "order_cutoff_timestamp")?;
            let destination_open_timestamp =
                optional_timestamp(batch, row, spec, "destination_open_timestamp")?;
            let selected_event_timestamp =
                required_timestamp(batch, row, spec, "selected_event_timestamp")?;
            let selected_available_timestamp =
                required_timestamp(batch, row, spec, "selected_available_timestamp")?;
            let reason = required_string(batch, row, spec, "reason")?;
            database
                .prepare_cached("INSERT INTO eligibility_actual(feature_id, session_label, source_session_label, source_row_id, destination_session_label, cutoff_ns, destination_open_ns, selected_event_ns, selected_available_ns, eligible, reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)")
                .and_then(|mut statement| statement.execute(params![
                        feature_id,
                        mapping_session,
                        session,
                        source_row_id,
                        destination_session_label,
                        order_cutoff_timestamp,
                        destination_open_timestamp,
                        selected_event_timestamp,
                        selected_available_timestamp,
                        i64::from(eligible),
                        reason,
                    ]))
                .map_err(|error| format!("{} duplicate eligibility evidence: {error}", spec.table_id))?;
        }
        role => return Err(format!("{} has unsupported role {role}", spec.table_id)),
    }
    Ok(())
}

pub(super) fn validate_cash_open_quote_bindings(
    manifest: &MarketDataBundleV3,
    database: &Connection,
) -> Result<(), String> {
    let Some(spec) = manifest.tables.cash_open_quote_evidence.as_ref() else {
        return Ok(());
    };
    let mut statement = database
        .prepare("SELECT q.quote_row_id, q.execution_source_row_id, q.stream_id, q.symbol, q.instrument_id, q.session_label, q.event_ns, q.available_ns, c.capacity_source_row_id FROM cash_open_quote_evidence q LEFT JOIN execution_rows e ON e.source_row_id=q.execution_source_row_id LEFT JOIN cash_execution_evidence c ON c.source_row_id=q.execution_source_row_id LEFT JOIN sessions s ON s.calendar_id=?1 AND s.session_label=q.session_label WHERE e.source_row_id IS NULL OR c.source_row_id IS NULL OR s.session_label IS NULL OR q.stream_id<>e.stream_id OR q.symbol<>e.symbol OR q.session_label<>e.session_label OR c.stream_id<>q.stream_id OR c.symbol<>q.symbol OR c.instrument_id<>q.instrument_id OR c.session_label<>q.session_label OR c.event_ns<>e.event_ns OR s.open_ns<>q.event_ns OR c.capacity_source_row_id=''")
        .map_err(|error| format!("{} quote join prepare: {error}", spec.table_id))?;
    let mut rows = statement
        .query(params![manifest.execution_stream.calendar_id])
        .map_err(|error| format!("{} quote join query: {error}", spec.table_id))?;
    if rows.next().map_err(|error| format!("{} quote join row: {error}", spec.table_id))?.is_some() {
        return Err(format!("{} quote parent/session identity is inconsistent", spec.table_id));
    }
    let mut capacity_statement = database
        .prepare("SELECT q.quote_row_id FROM cash_open_quote_evidence q JOIN cash_execution_evidence c ON c.source_row_id=q.execution_source_row_id LEFT JOIN cash_execution_evidence p ON p.source_row_id=c.capacity_source_row_id WHERE (c.capacity_source_row_id=c.source_row_id AND NOT (c.capacity_atoms='0' AND c.capacity_completed_ns=c.event_ns AND c.event_ns=(SELECT MIN(first_row.event_ns) FROM cash_execution_evidence first_row WHERE first_row.stream_id=c.stream_id AND first_row.instrument_id=c.instrument_id))) OR (c.capacity_source_row_id<>c.source_row_id AND (p.source_row_id IS NULL OR p.stream_id<>c.stream_id OR p.symbol<>c.symbol OR p.instrument_id<>c.instrument_id OR p.capacity_source_identity<>c.capacity_source_identity OR p.available_ns>q.event_ns OR p.event_ns>=q.event_ns OR p.event_ns<>c.capacity_completed_ns OR c.capacity_completed_ns>q.event_ns)) LIMIT 1")
        .map_err(|error| format!("{} quote capacity prepare: {error}", spec.table_id))?;
    let late_capacity: Option<String> = capacity_statement
        .query_row([], |row| row.get(0))
        .optional()
        .map_err(|error| format!("{} quote capacity query: {error}", spec.table_id))?;
    if late_capacity.is_some() {
        return Err(format!("{} prior capacity is unavailable by session open", spec.table_id));
    }
    Ok(())
}

fn required_i64_value(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<i64, String> {
    let index = field_index(spec, name)?;
    if batch.column(index).is_null(row) {
        return Err(format!("{}.{} cannot be null", spec.table_id, name));
    }
    batch
        .column(index)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| format!("{}.{} must be int64", spec.table_id, name))
        .map(|values| values.value(row))
}

fn required_atom_i128(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<i128, String> {
    let value = required_string(batch, row, spec, name)?;
    value.parse::<i128>().map_err(|error| {
        format!(
            "{}.{} must be a decimal integer atom: {error}",
            spec.table_id, name
        )
    })
}

fn cash_capacity_matches_parent(atoms: i128, scale: i64, increment: i64, parent: f64) -> bool {
    if scale < 0 || increment <= 0 { return false; }
    crate::binance_market_data_ingress::derived_cash_capacity_atoms(parent, scale as usize, increment as i128)
        .ok().and_then(|value| value.parse::<i128>().ok()) == Some(atoms)
}

#[cfg(test)]
#[test]
fn seal_capacity_matches_only_declared_lot_floor() {
    assert!(cash_capacity_matches_parent(1998089160500, 8, 100, 19980.89160504));
    assert!(!cash_capacity_matches_parent(1998089160600, 8, 100, 19980.89160504));
    assert!(!cash_capacity_matches_parent(1998089160400, 8, 100, 19980.89160504));
}

fn cash_atoms_match_parent(atoms: i128, scale: i64, parent: f64) -> bool {
    if !(0..=18).contains(&scale) || !parent.is_finite() {
        return false;
    }
    let decoded = atoms as f64 / 10_f64.powi(scale as i32);
    decoded.to_bits() == parent.to_bits()
}

pub(crate) fn exact_fractional_sixtyfourth_atoms(
    parent: f64,
    scale: i64,
    increment: i64,
) -> Option<i128> {
    if !parent.is_finite()
        || parent <= 0.0
        || parent >= ((1_u64 << 40) as f64)
        || !(3..=18).contains(&scale)
        || increment <= 0
    {
        return None;
    }
    let scale_pow10 = 10_i128.checked_pow(scale as u32)?;
    let increment_i128 = i128::from(increment);
    if increment_i128.checked_mul(1000)? > scale_pow10 {
        return None;
    }
    let scaled64 = parent * 64.0;
    if !scaled64.is_finite() || scaled64.fract() != 0.0 {
        return None;
    }
    let numer64 = scaled64 as i128;
    // Reduced denominator of numer64 / 64 lies in {16, 32, 64} iff numer64 % 8 != 0.
    if numer64 <= 0 || numer64 % 8 == 0 {
        return None;
    }
    let numerator = numer64.checked_mul(scale_pow10)?;
    let denominator = increment_i128.checked_mul(64)?;
    let mut quotient = numerator / denominator;
    let remainder = numerator % denominator;
    if remainder == 0 {
        return None;
    }
    let twice_remainder = remainder.checked_mul(2)?;
    if twice_remainder > denominator || (twice_remainder == denominator && quotient % 2 != 0) {
        quotient = quotient.checked_add(1)?;
    }
    let atoms = quotient.checked_mul(increment_i128)?;
    if atoms <= 0 {
        return None;
    }
    Some(atoms)
}

pub(crate) fn cash_v3_price_matches_parent(
    atoms: i128,
    source_bits: &str,
    source_precision: &str,
    normalization: &str,
    scale: i64,
    increment: i64,
    parent: f64,
) -> bool {
    if source_bits.len() != 16 || !(0..=18).contains(&scale) || increment <= 0 {
        return false;
    }
    let Ok(bits) = u64::from_str_radix(source_bits, 16) else {
        return false;
    };
    if bits != parent.to_bits() || !parent.is_finite() || parent <= 0.0 {
        return false;
    }
    let exact_parent_tick = cash_atoms_match_parent(atoms, scale, parent)
        && matches!(
            source_precision,
            "float64_exact_tick" | "binary32_widened_float64"
        );
    if normalization == "exact_tick" {
        if !exact_parent_tick || atoms % i128::from(increment) != 0 {
            return false;
        }
        if source_precision == "binary32_widened_float64" {
            let narrowed = parent as f32;
            return (narrowed as f64).to_bits() == parent.to_bits();
        }
        return source_precision == "float64_exact_tick";
    }
    if normalization == "nearest_tick_round_half_even_from_exact_sixtyfourth" {
        return source_precision == "exact_fractional_sixtyfourth_float64"
            && exact_fractional_sixtyfourth_atoms(parent, scale, increment) == Some(atoms);
    }
    if normalization != "nearest_tick_within_half_binary32_ulp"
        || source_precision != "binary32_widened_float64"
        || (parent as f32 as f64).to_bits() != parent.to_bits()
        || atoms <= 0
        || atoms % i128::from(increment) != 0
    {
        return false;
    }
    let source32 = parent as f32;
    let source32_bits = source32.to_bits();
    if source32_bits == 0 || source32_bits >= f32::MAX.to_bits() {
        return false;
    }
    let previous = f32::from_bits(source32_bits - 1) as f64;
    let following = f32::from_bits(source32_bits + 1) as f64;
    let ulp = (source32 as f64 - previous).min(following - source32 as f64);
    let scale_factor = 10_f64.powi(scale as i32);
    let tick = increment as f64 / scale_factor;
    if !ulp.is_finite() || ulp <= 0.0 || tick <= ulp {
        return false;
    }
    let tick_ordinal = parent * scale_factor / increment as f64;
    if !tick_ordinal.is_finite() || tick_ordinal.abs() >= (i128::MAX as f64) {
        return false;
    }
    let lower = tick_ordinal.floor();
    let fraction = tick_ordinal - lower;
    if fraction == 0.5 {
        return false;
    }
    let nearest = if fraction < 0.5 { lower } else { lower + 1.0 };
    let Some(expected_atoms) = (nearest as i128).checked_mul(i128::from(increment)) else {
        return false;
    };
    if expected_atoms != atoms {
        return false;
    }
    let decoded_tick = atoms as f64 / scale_factor;
    (parent - decoded_tick).abs() <= ulp / 2.0
}

fn cash_v3_prices_match_parent(
    source: (&str, &str, &str, &str, &str, &str),
    open_atoms: i128,
    close_atoms: i128,
    scale: i64,
    increment: i64,
    execution_open: f64,
    execution_close: f64,
) -> bool {
    let (open_bits, close_bits, open_precision, close_precision, open_method, close_method) = source;
    cash_v3_price_matches_parent(
        open_atoms,
        open_bits,
        open_precision,
        open_method,
        scale,
        increment,
        execution_open,
    ) && cash_v3_price_matches_parent(
        close_atoms,
        close_bits,
        close_precision,
        close_method,
        scale,
        increment,
        execution_close,
    )
}

fn validate_cash_execution_v2_bindings(
    manifest: &MarketDataBundleV3,
    database: &Connection,
) -> Result<(), String> {
    let Some(spec) = manifest
        .tables
        .cash_execution_evidence
        .as_ref()
        .filter(|table| matches!(table.role.as_str(), "cash_execution_evidence_v2" | "cash_execution_evidence_v3"))
    else {
        return Ok(());
    };
    let mismatched: i64 = database
        .query_row(
            "SELECT (SELECT COUNT(*) FROM execution_rows e LEFT JOIN cash_execution_evidence c ON c.source_row_id=e.source_row_id WHERE c.source_row_id IS NULL) + (SELECT COUNT(*) FROM cash_execution_evidence c LEFT JOIN execution_rows e ON e.source_row_id=c.source_row_id WHERE e.source_row_id IS NULL)",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("{} row-set equality check: {error}", spec.table_id))?;
    if mismatched != 0 {
        return Err(format!(
            "{} source-row ID set must exactly equal execution_rows",
            spec.table_id
        ));
    }
    let execution_count: i64 = database
        .query_row("SELECT COUNT(*) FROM execution_rows", [], |row| row.get(0))
        .map_err(|error| format!("{} execution row count: {error}", spec.table_id))?;
    let evidence_count: i64 = database
        .query_row(
            "SELECT COUNT(*) FROM cash_execution_evidence",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("{} evidence row count: {error}", spec.table_id))?;
    if execution_count != evidence_count || evidence_count as usize != spec.row_count {
        return Err(format!(
            "{} actual row count must equal execution rows and manifest row_count",
            spec.table_id
        ));
    }
    Ok(())
}

pub(super) fn validate_raw_stream_bindings(
    manifest: &MarketDataBundleV3,
    database: &Connection,
) -> Result<(), String> {
    let stream = &manifest.execution_stream;
    let symbols: BTreeSet<&str> = stream.symbols.iter().map(String::as_str).collect();
    let mut statement = database
        .prepare("SELECT source_row_id, stream_id, symbol, session_label, event_ns FROM execution_rows ORDER BY event_ns ASC, source_row_id COLLATE BINARY ASC")
        .map_err(|error| error.to_string())?;
    let mut rows = statement.query([]).map_err(|error| error.to_string())?;
    while let Some(row) = rows.next().map_err(|error| error.to_string())? {
        let source_row_id: String = row.get(0).map_err(|error| error.to_string())?;
        let stream_id: String = row.get(1).map_err(|error| error.to_string())?;
        let symbol: String = row.get(2).map_err(|error| error.to_string())?;
        let session_label: String = row.get(3).map_err(|error| error.to_string())?;
        let event_ns: i64 = row.get(4).map_err(|error| error.to_string())?;
        let session_bounds: Option<(i64, i64)> = database
            .prepare_cached("SELECT open_ns, close_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2")
            .and_then(|mut statement| statement.query_row(params![stream.calendar_id, session_label], |session| Ok((session.get(0)?, session.get(1)?))))
            .optional()
            .map_err(|error| error.to_string())?;
        let event_matches_session =
            session_bounds.is_some_and(|(open_ns, close_ns)| match stream.bar_spec.unit.as_str() {
                "minute" | "hour" => {
                    let unit_seconds = if stream.bar_spec.unit == "minute" {
                        60_i64
                    } else {
                        3_600_i64
                    };
                    let interval_ns = unit_seconds
                        .checked_mul(stream.bar_spec.step as i64)
                        .and_then(|value| value.checked_mul(1_000_000_000));
                    event_ns >= open_ns
                        && event_ns <= close_ns
                        && interval_ns.is_some_and(|interval| {
                            let elapsed = event_ns - open_ns;
                            let aligned = elapsed % interval == 0;
                            aligned
                                || (event_ns == close_ns
                                    && stream.bar_spec.partial_final_bar_policy == "emit"
                                    && elapsed % interval > 0
                                    && elapsed % interval < interval)
                        })
                }
                _ => event_ns == close_ns,
            });
        if stream_id != stream.stream_id {
            return Err(format!(
                "execution row {source_row_id} stream binding is invalid: expected={}, observed={}",
                stream.stream_id, stream_id
            ));
        }
        if !symbols.contains(symbol.as_str()) {
            return Err(format!(
                "execution row {source_row_id} symbol binding is invalid: symbol {symbol} is not declared"
            ));
        }
        if session_bounds.is_none() {
            return Err(format!(
                "execution row {source_row_id} session binding is invalid: calendar={} has no session {}",
                stream.calendar_id, session_label
            ));
        }
        if !event_matches_session {
            return Err(format!(
                "execution row {source_row_id} session binding is invalid: event_ns={} does not match calendar={} session={}",
                event_ns, stream.calendar_id, session_label
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod cash_evidence_v3_tests {
    use super::cash_v3_price_matches_parent;

    fn bits(value: f64) -> String {
        format!("{:016x}", value.to_bits())
    }

    #[test]
    fn v3_accepts_widened_binary32_nearest_cent_and_requires_parent_bit_identity() {
        let source = 763.1500244140625_f64;
        let source_bits = bits(source);
        assert!(cash_v3_price_matches_parent(
            76_315,
            &source_bits,
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            2,
            1,
            source,
        ));
        assert!(!cash_v3_price_matches_parent(
            76_315,
            "4087d93340000001",
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            2,
            1,
            source,
        ));
    }

    #[test]
    fn v3_rejects_non_f32_off_tick_ambiguous_ticks_half_ulp_and_midpoints() {
        let non_f32 = 763.1500000001_f64;
        assert!(!cash_v3_price_matches_parent(
            76_315,
            &bits(non_f32),
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            2,
            1,
            non_f32,
        ));
        let source = 763.1500244140625_f64;
        assert!(!cash_v3_price_matches_parent(
            7_631_500_000,
            &bits(source),
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            8,
            1,
            source,
        ));
        let beyond_half_ulp = 763.1500854492188_f64;
        assert!(!cash_v3_price_matches_parent(
            76_315,
            &bits(beyond_half_ulp),
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            2,
            1,
            beyond_half_ulp,
        ));
        let midpoint = 1.25_f64;
        assert!(!cash_v3_price_matches_parent(
            10,
            &bits(midpoint),
            "binary32_widened_float64",
            "nearest_tick_within_half_binary32_ulp",
            1,
            5,
            midpoint,
        ));
    }

    #[test]
    fn v3_exact_ticks_remain_direct_for_float64_sources() {
        let exact_tick = 763.15_f64;
        assert!(cash_v3_price_matches_parent(
            76_315,
            &bits(exact_tick),
            "float64_exact_tick",
            "exact_tick",
            2,
            1,
            exact_tick,
        ));
    }

    #[test]
    fn v3_accepts_exact_pre_decimalization_sixtyfourth_ticks_and_rejects_bad_residuals() {
        // SPY 1993-01-29..2001-01-19 exact fractional quotes on scale=3, increment=1 grid:
        for (source, expected_atoms) in [
            (43.96875_f64, 43_969_i128),    // 1407/32 -> nearest mill
            (43.9375_f64, 43_938_i128),     // 703/16  -> midpoint 43937.5 round-half-even
            (44.8125_f64, 44_812_i128),     // 717/16  -> midpoint 44812.5 round-half-even
            (133.453125_f64, 133_453_i128), // 8541/64 -> nearest mill
            (134.015625_f64, 134_016_i128), // 8577/64 -> nearest mill
        ] {
            assert!(cash_v3_price_matches_parent(
                expected_atoms,
                &bits(source),
                "exact_fractional_sixtyfourth_float64",
                "nearest_tick_round_half_even_from_exact_sixtyfourth",
                3,
                1,
                source,
            ));
        }

        // Wrong tie-breaking (half-up 44813 instead of round-half-even 44812) must fail closed.
        assert!(!cash_v3_price_matches_parent(
            44_813,
            &bits(44.8125_f64),
            "exact_fractional_sixtyfourth_float64",
            "nearest_tick_round_half_even_from_exact_sixtyfourth",
            3,
            1,
            44.8125_f64,
        ));

        // Coarse cent grid (scale=2, tick=0.01 > 0.001) must fail closed.
        assert!(!cash_v3_price_matches_parent(
            4_397,
            &bits(43.96875_f64),
            "exact_fractional_sixtyfourth_float64",
            "nearest_tick_round_half_even_from_exact_sixtyfourth",
            2,
            1,
            43.96875_f64,
        ));

        // Finer dyadic denominator 1/128 (43.9765625) and arbitrary off-tick (43.9688) must fail closed.
        for bad in [43.9765625_f64, 43.9688_f64] {
            assert!(!cash_v3_price_matches_parent(
                (bad * 1000.0).round() as i128,
                &bits(bad),
                "exact_fractional_sixtyfourth_float64",
                "nearest_tick_round_half_even_from_exact_sixtyfourth",
                3,
                1,
                bad,
            ));
        }

        // Already-exact tick at scale=4 (43.9375 -> 439375) must not claim fractional normalization.
        assert!(!cash_v3_price_matches_parent(
            439_375,
            &bits(43.9375_f64),
            "exact_fractional_sixtyfourth_float64",
            "nearest_tick_round_half_even_from_exact_sixtyfourth",
            4,
            1,
            43.9375_f64,
        ));
    }
}

#[cfg(test)]
mod cancellation_tests {
    use super::*;
    use std::{cell::Cell, collections::BTreeSet};

    #[test]
    #[ignore = "requires LO2CIN4BT_REPLAY_TEST_MANIFEST sealed source; no financial run"]
    fn cash_batch_fingerprint_rejects_source_change_and_cancellation() {
        let manifest_path = PathBuf::from(std::env::var("LO2CIN4BT_REPLAY_TEST_MANIFEST").expect("explicit sealed fixture required"));
        let source = manifest_path.parent().unwrap();
        let manifest: MarketDataBundleV3 = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let temp = tempfile::tempdir().unwrap();
        for spec in flattened_tables(&manifest) {
            let mut paths = vec![spec.path.as_str()];
            if let Some(input) = &spec.source_derivation_input { paths.push(input.path.as_str()); }
            for path in paths {
                let dest = temp.path().join(path);
                std::fs::create_dir_all(dest.parent().unwrap()).unwrap();
                std::fs::copy(source.join(path), dest).unwrap();
            }
        }
        let root = temp.path().to_string_lossy().to_string();
        let expected = cash_batch_source_fingerprint(&manifest, &root, &|| false).unwrap();
        verify_cash_batch_source_fingerprint(&manifest, &root, &|| false, &expected).unwrap();
        assert!(cash_batch_source_fingerprint(&manifest, &root, &|| true).unwrap_err().contains("canceled"));
        let target = temp.path().join(&flattened_tables(&manifest)[0].path);
        use std::io::Write;
        std::fs::OpenOptions::new().append(true).open(target).unwrap().write_all(b"changed").unwrap();
        assert!(verify_cash_batch_source_fingerprint(&manifest, &root, &|| false, &expected).unwrap_err().contains("changed"));
    }

    #[test]
    #[ignore = "requires LO2CIN4BT_REPLAY_TEST_MANIFEST sealed source; no financial run"]
    fn replay_cancel_stops_after_first_batch() {
        let manifest_path = PathBuf::from(std::env::var("LO2CIN4BT_REPLAY_TEST_MANIFEST").expect("explicit sealed fixture required"));
        let root = manifest_path.parent().unwrap();
        let manifest: MarketDataBundleV3 = serde_json::from_slice(&std::fs::read(&manifest_path).unwrap()).unwrap();
        let original_hash = manifest.seal.content_hash.clone();
        let source_hashes: Vec<_> = flattened_tables(&manifest).iter().map(|spec| sha256_file(&root.join(&spec.path)).unwrap()).collect();
        let input = || MarketDataBundleV3ReplayInput { manifest: manifest.clone(), bundle_root: root.to_string_lossy().into_owned(), batch_rows: 1 };
        struct FirstBatch(Cell<usize>);
        impl MarketDataBundleV3ReplayBatchConsumer for FirstBatch {
            fn checkpoint(&mut self) -> Result<(), String> {
                if self.0.get() > 0 { Err("canceled".into()) } else { Ok(()) }
            }
            fn consume_validated_batch(&mut self, _: &TableSpec, _: &RecordBatch) -> Result<(), String> {
                self.0.set(self.0.get() + 1); Ok(())
            }
        }
        fn scratch_paths() -> BTreeSet<PathBuf> {
            std::fs::read_dir(std::env::temp_dir()).unwrap().filter_map(Result::ok)
                .filter(|e| e.file_name().to_string_lossy().starts_with(SCRATCH_PREFIX))
                .map(|e| e.path()).collect()
        }
        let before = scratch_paths();
        let mut consumer = FirstBatch(Cell::new(0));
        let error = replay_market_data_bundle_v3_with_consumer(input(), &mut consumer).expect_err("canceled replay cannot succeed");
        assert_eq!(error, "canceled");
        assert_eq!(consumer.0.get(), 1);
        assert_eq!(scratch_paths(), before);
        let report = replay_market_data_bundle_v3_with_cancellation(input(), &|| false).unwrap();
        assert_eq!(report.content_hash, original_hash);
        let after: Vec<_> = flattened_tables(&manifest).iter().map(|spec| sha256_file(&root.join(&spec.path)).unwrap()).collect();
        assert_eq!(source_hashes, after);
        assert_eq!(scratch_paths(), before);
    }
}
