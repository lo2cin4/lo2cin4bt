use super::*;

pub fn replay_market_data_bundle_v3(
    input: MarketDataBundleV3ReplayInput,
) -> Result<MarketDataBundleV3ReplayReport, String> {
    let mut consumer = NoopReplayBatchConsumer;
    replay_market_data_bundle_v3_with_consumer(input, &mut consumer)
}

pub(crate) fn replay_market_data_bundle_v3_with_consumer(
    input: MarketDataBundleV3ReplayInput,
    consumer: &mut dyn MarketDataBundleV3ReplayBatchConsumer,
) -> Result<MarketDataBundleV3ReplayReport, String> {
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err(format!("batch_rows must be within 1..={MAX_BATCH_ROWS}"));
    }
    validate_manifest_contract(&input.manifest)?;
    let root = Path::new(&input.bundle_root)
        .canonicalize()
        .map_err(|error| format!("bundle_root cannot be resolved: {error}"))?;
    if !root.is_dir() {
        return Err("bundle_root must be a directory".to_string());
    }

    let temp_root = std::env::temp_dir()
        .canonicalize()
        .map_err(|error| format!("scratch base cannot be resolved: {error}"))?;
    let stale_scratch_recovered = recover_stale_scratch(&temp_root)?;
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
    let database_path = scratch.path().join("evidence.sqlite3");
    let mut database = Connection::open(&database_path).map_err(|error| error.to_string())?;
    prepare_evidence_database(&database, SQLITE_MAX_PAGE_COUNT)?;
    let mut state = ReplayState::default();
    let mut reports = Vec::new();
    for spec in flattened_tables(&input.manifest) {
        reports.push(replay_table(
            &root,
            spec,
            input.batch_rows,
            &mut database,
            &mut state,
            consumer,
        )?);
    }
    validate_raw_stream_bindings(&input.manifest, &database)?;
    validate_recomputed_eligibility(&input.manifest, &database)?;
    let scratch_peak_bytes = database_path.metadata().map(|item| item.len()).unwrap_or(0);
    let content_hash = recompute_seal_hash(&input.manifest)?;
    if content_hash != input.manifest.seal.content_hash {
        return Err("MarketDataBundle v3 canonical seal content_hash mismatch".to_string());
    }
    let bundle_id = format!("mdbv3-sha256-{content_hash}");
    if input.manifest.bundle_id != bundle_id {
        return Err("MarketDataBundle v3 bundle_id does not match the full seal hash".to_string());
    }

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
            database
                .prepare_cached("INSERT INTO execution_rows(source_row_id, stream_id, symbol, session_label, event_ns, available_ns) VALUES (?1, ?2, ?3, ?4, ?5, ?6)")
                .and_then(|mut statement| statement.execute(params![source_row_id, stream_id, symbol, session, event, available]))
                .map_err(|error| format!("{} duplicate execution evidence: {error}", spec.table_id))?;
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
            let mapping_order = format!("{feature_id}\u{1f}{session}\u{1f}{source_row_id}");
            validate_scoped_order(
                last_order_keys,
                format!("eligibility:{feature_id}"),
                0,
                &mapping_order,
                &spec.table_id,
            )?;
            let eligible = required_bool(batch, row, spec, "eligible")?;
            let destination_session_label =
                optional_string(batch, row, spec, "destination_session_label")?;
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
                .prepare_cached("INSERT INTO eligibility_actual(feature_id, session_label, source_row_id, destination_session_label, cutoff_ns, destination_open_ns, selected_event_ns, selected_available_ns, eligible, reason) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)")
                .and_then(|mut statement| statement.execute(params![
                        feature_id,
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
            .query_row(
                "SELECT open_ns, close_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                params![stream.calendar_id, session_label],
                |session| Ok((session.get(0)?, session.get(1)?)),
            )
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
