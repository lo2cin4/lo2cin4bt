use super::*;
use crate::engine_request::ExternalFeatureAlignmentPolicyV1;

fn local_file_event_matches_session(
    event_ns: i64,
    source_open: i64,
    source_close: i64,
    session_label: &str,
) -> bool {
    if event_ns >= source_open && event_ns <= source_close {
        return true;
    }
    // Date-only local reference files are parsed at UTC midnight.  They
    // still identify the official source session through source_session_label;
    // accept that canonical day marker before the session opens, but never a
    // timestamp from another day or a value after the session closes.
    event_ns < source_open
        && DateTime::<Utc>::from_timestamp(
            event_ns.div_euclid(1_000_000_000),
            event_ns.rem_euclid(1_000_000_000) as u32,
        )
        .is_some_and(|timestamp| timestamp.format("%Y-%m-%d").to_string() == session_label)
}

fn provider_session_close_reference_evidence_is_valid(
    expected_symbol: &str,
    observed_symbol: &str,
    event_ns: i64,
    available_ns: i64,
    source_close: i64,
    lag_ns: i64,
) -> bool {
    observed_symbol == expected_symbol
        && event_ns == source_close
        && available_ns.checked_sub(event_ns) == Some(lag_ns)
}

struct ProviderBarCloseEvidence<'a> {
    expected_symbol: &'a str,
    observed_symbol: &'a str,
    event_ns: i64,
    available_ns: i64,
    source_open: i64,
    source_close: i64,
    bar_spec: &'a BarSpec,
    lag_ns: i64,
}

fn provider_bar_close_reference_evidence_is_valid(evidence: ProviderBarCloseEvidence<'_>) -> bool {
    evidence.observed_symbol == evidence.expected_symbol
        && provider_bar_event_is_aligned(
            evidence.event_ns,
            evidence.source_open,
            evidence.source_close,
            evidence.bar_spec,
        )
        && evidence.available_ns.checked_sub(evidence.event_ns) == Some(evidence.lag_ns)
}

fn provider_bar_event_is_aligned(
    event_ns: i64,
    source_open: i64,
    source_close: i64,
    bar_spec: &BarSpec,
) -> bool {
    if event_ns < source_open || event_ns > source_close {
        return false;
    }
    match bar_spec.unit.as_str() {
        "minute" | "hour" => {
            let unit_seconds = if bar_spec.unit == "minute" {
                60_i64
            } else {
                3_600_i64
            };
            let interval_ns = unit_seconds
                .checked_mul(bar_spec.step as i64)
                .and_then(|value| value.checked_mul(1_000_000_000));
            interval_ns.is_some_and(|interval| {
                let elapsed = event_ns - source_open;
                (elapsed >= interval && elapsed % interval == 0)
                    || (event_ns == source_close
                        && bar_spec.partial_final_bar_policy == "emit"
                        && elapsed % interval > 0
                        && elapsed % interval < interval)
            })
        }
        _ => false,
    }
}

pub(super) fn eligibility_mapping_schema(spec: &TableSpec) -> Result<Arc<Schema>, String> {
    let fields = spec
        .ordered_fields
        .iter()
        .map(|field| {
            Ok(Field::new(
                &field.name,
                expected_arrow_type(&field.arrow_type)?,
                field.nullable,
            ))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(Arc::new(Schema::new(fields)))
}

pub(super) fn eligibility_mapping_batch(
    rows: &[DerivedEligibilityRow],
    schema: Arc<Schema>,
) -> Result<RecordBatch, String> {
    let arrays: Vec<ArrayRef> = vec![
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.feature_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.source_row_id.as_str()),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.source_session_label.as_str()),
        )),
        Arc::new(StringArray::from_iter(
            rows.iter()
                .map(|row| row.destination_session_label.as_deref()),
        )),
        Arc::new(
            TimestampNanosecondArray::from(
                rows.iter()
                    .map(|row| row.order_cutoff_ns)
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from(
                rows.iter()
                    .map(|row| row.destination_open_ns)
                    .collect::<Vec<_>>(),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(
                rows.iter().map(|row| row.selected_event_ns),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(
            TimestampNanosecondArray::from_iter_values(
                rows.iter().map(|row| row.selected_available_ns),
            )
            .with_timezone("UTC"),
        ),
        Arc::new(BooleanArray::from(
            rows.iter().map(|row| row.eligible).collect::<Vec<_>>(),
        )),
        Arc::new(StringArray::from_iter_values(
            rows.iter().map(|row| row.reason.as_str()),
        )),
    ];
    RecordBatch::try_new(schema, arrays).map_err(|error| error.to_string())
}

pub(super) fn write_eligibility_mapping_batch(
    rows: &mut Vec<DerivedEligibilityRow>,
    schema: &Arc<Schema>,
    spec: &TableSpec,
    writer: &mut ArrowWriter<File>,
    hasher: &mut Sha256,
    state: &mut ReplayState,
) -> Result<usize, String> {
    if rows.is_empty() {
        return Ok(0);
    }
    let batch = eligibility_mapping_batch(rows, Arc::clone(schema))?;
    if batch.num_rows() > MAX_BATCH_ROWS || batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES
    {
        return Err("eligibility_mapping derived batch exceeds resource limits".to_string());
    }
    validate_arrow_schema(batch.schema_ref().fields(), spec)?;
    for row in 0..batch.num_rows() {
        hash_logical_row(hasher, &batch, row, spec)?;
    }
    writer
        .write(&batch)
        .map_err(|error| format!("eligibility_mapping writer: {error}"))?;
    writer
        .flush()
        .map_err(|error| format!("eligibility_mapping writer flush: {error}"))?;
    validate_parquet_row_group_budgets(writer.flushed_row_groups(), spec)?;
    state.batches += 1;
    state.peak_batch_rows = state.peak_batch_rows.max(batch.num_rows());
    let count = batch.num_rows();
    rows.clear();
    Ok(count)
}

fn is_asof_alignment(stream: &ReferenceStream) -> bool {
    matches!(
        stream.feature_identity.alignment.policy_version,
        ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
    )
}

fn expected_mapping_row_count(
    manifest: &MarketDataBundleV3,
    database: &Connection,
) -> Result<i64, String> {
    let destination_calendar = &manifest.mapping_derivation_policy.destination_calendar_id;
    let mut count = 0_i64;
    for stream in &manifest.reference_streams {
        if !is_asof_alignment(stream) {
            let distinct_source_sessions: i64 = database
                .query_row(
                    "SELECT COUNT(*) FROM (SELECT DISTINCT session_label FROM reference_rows WHERE feature_id=?1)",
                    params![stream.feature_id],
                    |row| row.get(0),
                )
                .map_err(|error| error.to_string())?;
            count += distinct_source_sessions;
            continue;
        }
        let mut destinations = database
            .prepare(
                "SELECT session_label, open_ns FROM sessions WHERE calendar_id=?1 ORDER BY session_label COLLATE BINARY ASC",
            )
            .map_err(|error| error.to_string())?;
        let mut rows = destinations
            .query(params![destination_calendar])
            .map_err(|error| error.to_string())?;
        while let Some(row) = rows.next().map_err(|error| error.to_string())? {
            let open_ns: i64 = row.get(1).map_err(|error| error.to_string())?;
            let cutoff = open_ns
                .checked_sub(1_000_000_000)
                .ok_or_else(|| "destination cutoff underflow".to_string())?;
            if stream.feature_identity.alignment.uses_previous_source_session() {
                let label: String = row.get(0).map_err(|error| error.to_string())?;
                count += i64::from(previous_session_row(stream, database, &label, cutoff)?.is_some());
                continue;
            }
            let candidate: Option<i64> = database
                .query_row(
                    "SELECT 1 FROM reference_rows WHERE feature_id=?1 AND available_ns<=?2 LIMIT 1",
                    params![stream.feature_id, cutoff],
                    |candidate| candidate.get(0),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            if candidate.is_some() {
                count += 1;
            }
        }
    }
    Ok(count)
}

fn validated_asof_candidates(
    stream: &ReferenceStream,
    database: &Connection,
) -> Result<(), String> {
    let lag_ns = parse_pt_seconds_ns(stream.availability_identity.lag())?;
    let mut candidates = database
        .prepare(
            "SELECT source_row_id, symbol, session_label, event_ns, available_ns FROM reference_rows WHERE feature_id=?1 ORDER BY available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC",
        )
        .map_err(|error| error.to_string())?;
    let mut rows = candidates
        .query(params![stream.feature_id])
        .map_err(|error| error.to_string())?;
    while let Some(candidate) = rows.next().map_err(|error| error.to_string())? {
        let _source_row_id: String = candidate.get(0).map_err(|error| error.to_string())?;
        let symbol: String = candidate.get(1).map_err(|error| error.to_string())?;
        let source_session_label: String = candidate.get(2).map_err(|error| error.to_string())?;
        let event_ns: i64 = candidate.get(3).map_err(|error| error.to_string())?;
        let available_ns: i64 = candidate.get(4).map_err(|error| error.to_string())?;
        let source_session: Option<(i64, i64)> = database
            .query_row(
                "SELECT open_ns, close_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                params![stream.calendar_id, source_session_label],
                |source| Ok((source.get(0)?, source.get(1)?)),
            )
            .optional()
            .map_err(|error| error.to_string())?;
        let (source_open, source_close) = source_session.ok_or_else(|| {
            format!(
                "reference {} source session {} is missing",
                stream.feature_id, source_session_label
            )
        })?;
        let evidence_valid = match (&stream.source, &stream.availability_identity) {
            (
                ReferenceSource::ProviderBars {
                    symbol: expected_symbol,
                    ..
                },
                AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { .. },
            ) => provider_session_close_reference_evidence_is_valid(
                expected_symbol,
                &symbol,
                event_ns,
                available_ns,
                source_close,
                lag_ns,
            ),
            (
                ReferenceSource::ProviderBars {
                    symbol: expected_symbol,
                    ..
                },
                AvailabilityIdentity::ProviderBarClosePlusAssumedLag { .. },
            ) => provider_bar_close_reference_evidence_is_valid(ProviderBarCloseEvidence {
                expected_symbol,
                observed_symbol: &symbol,
                event_ns,
                available_ns,
                source_open,
                source_close,
                bar_spec: &stream.bar_spec,
                lag_ns,
            }),
            (ReferenceSource::LocalFile { .. }, AvailabilityIdentity::ExplicitColumn { .. }) => {
                !symbol.is_empty()
                    && local_file_event_matches_session(
                        event_ns,
                        source_open,
                        source_close,
                        &source_session_label,
                    )
                    && available_ns >= event_ns
            }
            _ => false,
        };
        if !evidence_valid {
            return Err(format!(
                "reference {} session/availability evidence is invalid",
                stream.feature_id
            ));
        }
    }
    Ok(())
}

type SelectedReferenceRow = (String, String, i64, i64);

fn previous_session_row(
    stream: &ReferenceStream,
    database: &Connection,
    destination: &str,
    cutoff: i64,
) -> Result<Option<SelectedReferenceRow>, String> {
    let mut previous_query = database.prepare_cached(
        "SELECT session_label FROM sessions WHERE calendar_id=?1 AND session_label<?2
         ORDER BY session_label DESC LIMIT 1",
    ).map_err(|error| error.to_string())?;
    let previous: Option<String> = previous_query
        .query_row(params![stream.calendar_id, destination], |row| row.get(0))
        .optional()
        .map_err(|error| error.to_string())?;
    let Some(previous) = previous else { return Ok(None); };
    let mut coverage_query = database.prepare_cached(
        "SELECT 1 FROM sessions WHERE calendar_id=?1 AND session_label>=?2 LIMIT 1",
    ).map_err(|error| error.to_string())?;
    if !coverage_query.exists(params![stream.calendar_id, destination])
        .map_err(|error| error.to_string())?
    {
        return Err(format!(
            "previous_source_session outside source schedule coverage: {}:{destination}",
            stream.feature_id
        ));
    }
    let mut selection_query = database.prepare_cached(
        "SELECT source_row_id, session_label, event_ns, available_ns FROM reference_rows
         WHERE feature_id=?1 AND session_label=?2 AND available_ns<=?3
         ORDER BY available_ns DESC, event_ns DESC, source_row_id ASC LIMIT 1",
    ).map_err(|error| error.to_string())?;
    let row = selection_query
        .query_row(params![stream.feature_id, previous, cutoff], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))
        })
        .optional()
        .map_err(|error| error.to_string())?;
    row.map(Some).ok_or_else(|| format!(
        "previous_source_session missing or unavailable by cutoff: {}:{destination}:expected {previous}",
        stream.feature_id
    ))
}

fn asof_expected_row(
    stream: &ReferenceStream,
    database: &Connection,
    destination_label: &str,
    destination_open: i64,
) -> Result<Option<DerivedEligibilityRow>, String> {
    let cutoff = destination_open
        .checked_sub(1_000_000_000)
        .ok_or_else(|| "destination cutoff underflow".to_string())?;
    let previous_session = stream.feature_identity.alignment.uses_previous_source_session();
    let selected = if previous_session {
        previous_session_row(stream, database, destination_label, cutoff)?
    } else {
        database.query_row(
            "SELECT source_row_id, session_label, event_ns, available_ns FROM reference_rows WHERE feature_id=?1 AND available_ns<=?2 ORDER BY available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC LIMIT 1",
            params![stream.feature_id, cutoff],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()
        .map_err(|error| error.to_string())?
    };
    let Some((source_row_id, source_session_label, selected_event_ns, selected_available_ns)) =
        selected
    else {
        return Ok(None);
    };
    let fresh = if previous_session {
        true
    } else {
        let max_age_ns = parse_external_feature_max_age_ns(stream.availability_identity.max_age())
            .map_err(str::to_string)?;
        reference_is_fresh(destination_open, selected_available_ns, max_age_ns)?
    };
    Ok(Some(DerivedEligibilityRow {
        feature_id: stream.feature_id.clone(),
        source_row_id,
        source_session_label,
        destination_session_label: Some(destination_label.to_string()),
        order_cutoff_ns: Some(cutoff),
        destination_open_ns: Some(destination_open),
        selected_event_ns,
        selected_available_ns,
        eligible: fresh,
        reason: if fresh {
            "eligible_available_by_cutoff".to_string()
        } else {
            "stale_by_max_age".to_string()
        },
    }))
}

fn validate_sealed_stream_coverage(
    manifest: &MarketDataBundleV3,
    value: &Option<Value>,
    label: &str,
    stream_calendar_id: &str,
    stream_timezone: &str,
    stream_session_window_table: &str,
) -> Result<(), String> {
    let Some(value) = value else {
        return Err(format!("xm2c-1 eligibility {label} coverage is missing"));
    };
    let coverage: crate::engine_request::StreamRequestCoverageV1 =
        serde_json::from_value(value.clone())
            .map_err(|error| format!("xm2c-1 eligibility {label} coverage is invalid: {error}"))?;
    let contract = crate::engine_request::RequestCoverageContractV1 {
        contract_version: "xm2c-1".to_string(),
        execution: coverage.clone(),
        references: BTreeMap::new(),
    };
    contract
        .validate()
        .map_err(|error| format!("xm2c-1 eligibility {label} coverage failed: {error}"))?;
    let window = &coverage.declared_request_window;
    let calendar = manifest.calendars.get(stream_calendar_id).ok_or_else(|| {
        format!("xm2c-1 eligibility {label} calendar is missing: {stream_calendar_id}")
    })?;
    if window.calendar_id != stream_calendar_id
        || window.timezone != stream_timezone
        || calendar.calendar_id != window.calendar_id
        || calendar.timezone != window.timezone
        || calendar.rules_version != window.calendar_rules_version
        || calendar.logical_rows_hash != window.calendar_logical_rows_hash
        || calendar.session_window_table != stream_session_window_table
    {
        return Err(format!(
            "xm2c-1 eligibility {label} calendar identity does not match sealed stream"
        ));
    }
    let materialized = coverage
        .materialized_coverage
        .as_ref()
        .ok_or_else(|| format!("xm2c-1 eligibility {label} materialized coverage is missing"))?;
    let table = manifest
        .tables
        .session_windows
        .get(&calendar.session_window_table)
        .ok_or_else(|| {
            format!(
                "xm2c-1 eligibility {label} session table is missing: {}",
                calendar.session_window_table
            )
        })?;
    if materialized.session_window_table != calendar.session_window_table
        || materialized.session_window_table_logical_hash != table.logical_rows_hash
        || materialized.session_count != table.row_count as u64
        || materialized.row_count != table.row_count as u64
    {
        return Err(format!(
            "xm2c-1 eligibility {label} materialized coverage does not match sealed table"
        ));
    }
    if materialized.session_count == 0
        && (materialized.row_count != 0
            || materialized.first_session_label.is_some()
            || materialized.last_session_label.is_some())
    {
        return Err(format!(
            "xm2c-1 eligibility {label} all-closed coverage must be explicit zero"
        ));
    }
    Ok(())
}

pub(super) fn validate_sealed_request_coverage(
    manifest: &MarketDataBundleV3,
) -> Result<(), String> {
    let opt_in = manifest.request_coverage_contract_version.is_some()
        || manifest.execution_stream.request_coverage.is_some()
        || manifest
            .reference_streams
            .iter()
            .any(|stream| stream.request_coverage.is_some());
    if !opt_in {
        return Ok(());
    }
    if manifest.request_coverage_contract_version.as_deref() != Some("xm2c-1") {
        return Err("xm2c-1 eligibility coverage version is missing".to_string());
    }
    validate_sealed_stream_coverage(
        manifest,
        &manifest.execution_stream.request_coverage,
        "execution",
        &manifest.execution_stream.calendar_id,
        &manifest.execution_stream.timezone,
        &manifest.execution_stream.session_window_table,
    )?;
    for stream in &manifest.reference_streams {
        validate_sealed_stream_coverage(
            manifest,
            &stream.request_coverage,
            &format!("reference {}", stream.feature_id),
            &stream.calendar_id,
            &stream.timezone,
            &stream.session_window_table,
        )?;
    }
    Ok(())
}
pub(super) fn derive_eligibility_mapping(
    manifest: &MarketDataBundleV3,
    staging_root: &Path,
    draft_spec: &TableSpec,
    batch_rows: usize,
    database: &Connection,
    state: &mut ReplayState,
) -> Result<MarketDataTableReplayReport, String> {
    validate_sealed_request_coverage(manifest)?;
    if draft_spec.role != "eligibility_mapping" || batch_rows == 0 || batch_rows > MAX_BATCH_ROWS {
        return Err("eligibility_mapping derivation contract is invalid".to_string());
    }
    let expected_row_count = expected_mapping_row_count(manifest, database)?;
    let mut spec = draft_spec.clone();
    spec.row_count = usize::try_from(expected_row_count)
        .map_err(|_| "eligibility_mapping row_count exceeds platform limits".to_string())?;
    let destination_path = safe_staging_path(staging_root, &spec.path)?;
    if let Some(parent) = destination_path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|error| format!("eligibility_mapping directory: {error}"))?;
    }
    let destination = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&destination_path)
        .map_err(|error| format!("eligibility_mapping staging: {error}"))?;
    let schema = eligibility_mapping_schema(&spec)?;
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(batch_rows))
        .set_max_row_group_bytes(Some(MAX_ROW_GROUP_UNCOMPRESSED_BYTES as usize))
        .build();
    let mut writer = ArrowWriter::try_new(destination, Arc::clone(&schema), Some(properties))
        .map_err(|error| format!("eligibility_mapping writer: {error}"))?;
    let mut hasher = Sha256::new();
    start_logical_row_hash(&mut hasher, &spec)?;
    let mut pending = Vec::with_capacity(batch_rows);
    let mut row_count = 0usize;
    let mut batch_count = 0usize;
    let destination_calendar = &manifest.mapping_derivation_policy.destination_calendar_id;
    let mut streams = manifest.reference_streams.iter().collect::<Vec<_>>();
    streams.sort_by(|left, right| left.feature_id.cmp(&right.feature_id));

    for stream in streams {
        if is_asof_alignment(stream) {
            validated_asof_candidates(stream, database)?;
            let mut destinations = database
                .prepare(
                    "SELECT session_label, open_ns FROM sessions WHERE calendar_id=?1 ORDER BY session_label COLLATE BINARY ASC",
                )
                .map_err(|error| error.to_string())?;
            let mut destination_rows = destinations
                .query(params![destination_calendar])
                .map_err(|error| error.to_string())?;
            while let Some(destination) =
                destination_rows.next().map_err(|error| error.to_string())?
            {
                let destination_label: String =
                    destination.get(0).map_err(|error| error.to_string())?;
                let destination_open: i64 =
                    destination.get(1).map_err(|error| error.to_string())?;
                if let Some(row) =
                    asof_expected_row(stream, database, &destination_label, destination_open)?
                {
                    pending.push(row);
                    if pending.len() == batch_rows {
                        row_count += write_eligibility_mapping_batch(
                            &mut pending,
                            &schema,
                            &spec,
                            &mut writer,
                            &mut hasher,
                            state,
                        )?;
                        batch_count += 1;
                    }
                }
            }
            continue;
        }
        let lag_ns = parse_pt_seconds_ns(stream.availability_identity.lag())?;
        let max_age_ns = parse_external_feature_max_age_ns(stream.availability_identity.max_age())
            .map_err(str::to_string)?;
        let mut session_statement = database
            .prepare(
                "SELECT DISTINCT session_label FROM reference_rows WHERE feature_id=?1 ORDER BY session_label COLLATE BINARY ASC",
            )
            .map_err(|error| error.to_string())?;
        let mut session_rows = session_statement
            .query(params![stream.feature_id])
            .map_err(|error| error.to_string())?;
        while let Some(row) = session_rows.next().map_err(|error| error.to_string())? {
            let session_label: String = row.get(0).map_err(|error| error.to_string())?;
            let source_session: Option<(i64, i64)> = database
                .query_row(
                    "SELECT open_ns, close_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                    params![stream.calendar_id, session_label],
                    |source| Ok((source.get(0)?, source.get(1)?)),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            let (source_open, source_close) = source_session.ok_or_else(|| {
                format!(
                    "reference {} source session {session_label} is missing",
                    stream.feature_id
                )
            })?;
            let destination_open: Option<i64> = database
                .query_row(
                    "SELECT open_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                    params![destination_calendar, session_label],
                    |source| source.get(0),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            let order_cutoff = destination_open
                .map(|open| {
                    open.checked_sub(1_000_000_000)
                        .ok_or_else(|| "destination cutoff underflow".to_string())
                })
                .transpose()?;
            let mut candidate_statement = database
                .prepare(
                    "SELECT source_row_id, symbol, event_ns, available_ns FROM reference_rows WHERE feature_id=?1 AND session_label=?2 ORDER BY available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC",
                )
                .map_err(|error| error.to_string())?;
            let mut candidate_rows = candidate_statement
                .query(params![stream.feature_id, session_label])
                .map_err(|error| error.to_string())?;
            let mut newest: Option<(String, i64, i64)> = None;
            let mut newest_eligible: Option<(String, i64, i64)> = None;
            while let Some(candidate) = candidate_rows.next().map_err(|error| error.to_string())? {
                let source_row_id: String = candidate.get(0).map_err(|error| error.to_string())?;
                let symbol: String = candidate.get(1).map_err(|error| error.to_string())?;
                let event_ns: i64 = candidate.get(2).map_err(|error| error.to_string())?;
                let available_ns: i64 = candidate.get(3).map_err(|error| error.to_string())?;
                let evidence_valid = match (&stream.source, &stream.availability_identity) {
                    (
                        ReferenceSource::ProviderBars {
                            symbol: expected_symbol,
                            ..
                        },
                        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { .. },
                    ) => provider_session_close_reference_evidence_is_valid(
                        expected_symbol,
                        &symbol,
                        event_ns,
                        available_ns,
                        source_close,
                        lag_ns,
                    ),
                    (
                        ReferenceSource::ProviderBars {
                            symbol: expected_symbol,
                            ..
                        },
                        AvailabilityIdentity::ProviderBarClosePlusAssumedLag { .. },
                    ) => provider_bar_close_reference_evidence_is_valid(ProviderBarCloseEvidence {
                        expected_symbol,
                        observed_symbol: &symbol,
                        event_ns,
                        available_ns,
                        source_open,
                        source_close,
                        bar_spec: &stream.bar_spec,
                        lag_ns,
                    }),
                    (
                        ReferenceSource::LocalFile { .. },
                        AvailabilityIdentity::ExplicitColumn { .. },
                    ) => {
                        !symbol.is_empty()
                            && local_file_event_matches_session(
                                event_ns,
                                source_open,
                                source_close,
                                &session_label,
                            )
                            && available_ns >= event_ns
                    }
                    _ => false,
                };
                if !evidence_valid {
                    return Err(format!(
                        "reference {} session/availability evidence is invalid",
                        stream.feature_id
                    ));
                }
                let evidence = (source_row_id, event_ns, available_ns);
                if newest.is_none() {
                    newest = Some(evidence.clone());
                }
                if newest_eligible.is_none()
                    && order_cutoff
                        .zip(destination_open)
                        .is_some_and(|(cutoff, open)| {
                            available_by_order_cutoff(available_ns, cutoff, open)
                        })
                {
                    newest_eligible = Some(evidence);
                }
            }
            let newest = newest.ok_or_else(|| {
                format!(
                    "reference {} session {session_label} has no rows",
                    stream.feature_id
                )
            })?;
            let (selected, destination_session_label, eligible, reason) = match destination_open {
                None => (newest, None, false, "destination_session_missing"),
                Some(open) => match newest_eligible {
                    Some(selected) => {
                        let fresh = reference_is_fresh(open, selected.2, max_age_ns)?;
                        (
                            selected,
                            Some(session_label.clone()),
                            fresh,
                            if fresh {
                                "eligible_available_by_cutoff"
                            } else {
                                "stale_by_max_age"
                            },
                        )
                    }
                    None => (
                        newest,
                        Some(session_label.clone()),
                        false,
                        "available_after_cutoff",
                    ),
                },
            };
            pending.push(DerivedEligibilityRow {
                feature_id: stream.feature_id.clone(),
                source_row_id: selected.0,
                source_session_label: session_label,
                destination_session_label,
                order_cutoff_ns: order_cutoff,
                destination_open_ns: destination_open,
                selected_event_ns: selected.1,
                selected_available_ns: selected.2,
                eligible,
                reason: reason.to_string(),
            });
            if pending.len() == batch_rows {
                row_count += write_eligibility_mapping_batch(
                    &mut pending,
                    &schema,
                    &spec,
                    &mut writer,
                    &mut hasher,
                    state,
                )?;
                batch_count += 1;
            }
        }
    }
    if !pending.is_empty() {
        row_count += write_eligibility_mapping_batch(
            &mut pending,
            &schema,
            &spec,
            &mut writer,
            &mut hasher,
            state,
        )?;
        batch_count += 1;
    }
    let row_group_count = writer.flushed_row_groups().len();
    writer
        .close()
        .map_err(|error| format!("eligibility_mapping writer close: {error}"))?;
    OpenOptions::new()
        .write(true)
        .open(&destination_path)
        .and_then(|file| file.sync_all())
        .map_err(|error| format!("eligibility_mapping flush: {error}"))?;
    if row_count != spec.row_count {
        return Err(format!(
            "eligibility_mapping row_count mismatch: expected {}, derived {row_count}",
            spec.row_count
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
        logical_rows_hash: format!("{:x}", hasher.finalize()),
    })
}

pub(super) fn validate_recomputed_eligibility(
    manifest: &MarketDataBundleV3,
    database: &Connection,
) -> Result<(), String> {
    let destination_calendar = &manifest.mapping_derivation_policy.destination_calendar_id;
    let mut expected_count = 0usize;
    for stream in &manifest.reference_streams {
        if is_asof_alignment(stream) {
            validated_asof_candidates(stream, database)?;
            let mut destinations = database
                .prepare(
                    "SELECT session_label, open_ns FROM sessions WHERE calendar_id=?1 ORDER BY session_label COLLATE BINARY ASC",
                )
                .map_err(|error| error.to_string())?;
            let mut destination_rows = destinations
                .query(params![destination_calendar])
                .map_err(|error| error.to_string())?;
            while let Some(destination) =
                destination_rows.next().map_err(|error| error.to_string())?
            {
                let destination_label: String =
                    destination.get(0).map_err(|error| error.to_string())?;
                let destination_open: i64 =
                    destination.get(1).map_err(|error| error.to_string())?;
                let Some(expected_row) =
                    asof_expected_row(stream, database, &destination_label, destination_open)?
                else {
                    continue;
                };
                let actual: Option<(
                    String,
                    String,
                    Option<String>,
                    Option<i64>,
                    Option<i64>,
                    i64,
                    i64,
                    i64,
                    String,
                )> = database
                    .query_row(
                        "SELECT source_row_id, source_session_label, destination_session_label, cutoff_ns, destination_open_ns, selected_event_ns, selected_available_ns, eligible, reason FROM eligibility_actual WHERE feature_id=?1 AND session_label=?2",
                        params![stream.feature_id, destination_label],
                        |actual| Ok((actual.get(0)?, actual.get(1)?, actual.get(2)?, actual.get(3)?, actual.get(4)?, actual.get(5)?, actual.get(6)?, actual.get(7)?, actual.get(8)?)),
                    )
                    .optional()
                    .map_err(|error| error.to_string())?;
                let expected = (
                    expected_row.source_row_id,
                    expected_row.source_session_label,
                    expected_row.destination_session_label,
                    expected_row.order_cutoff_ns,
                    expected_row.destination_open_ns,
                    expected_row.selected_event_ns,
                    expected_row.selected_available_ns,
                    i64::from(expected_row.eligible),
                    expected_row.reason,
                );
                if actual != Some(expected) {
                    return Err(format!(
                        "eligibility mapping mismatch for {} destination {}",
                        stream.feature_id, destination_label
                    ));
                }
                expected_count += 1;
            }
            continue;
        }
        let lag_ns = parse_pt_seconds_ns(stream.availability_identity.lag())?;
        let max_age_ns = parse_external_feature_max_age_ns(stream.availability_identity.max_age())
            .map_err(str::to_string)?;
        let mut session_statement = database
            .prepare(
                "SELECT DISTINCT session_label FROM reference_rows WHERE feature_id=?1 ORDER BY session_label COLLATE BINARY ASC",
            )
            .map_err(|error| error.to_string())?;
        let mut session_rows = session_statement
            .query(params![stream.feature_id])
            .map_err(|error| error.to_string())?;
        while let Some(row) = session_rows.next().map_err(|error| error.to_string())? {
            let session_label: String = row.get(0).map_err(|error| error.to_string())?;
            let source_session: Option<(i64, i64)> = database
                .query_row(
                    "SELECT open_ns, close_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                    params![stream.calendar_id, session_label],
                    |source| Ok((source.get(0)?, source.get(1)?)),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            let (source_open, source_close) = source_session.ok_or_else(|| {
                format!(
                    "reference {} source session {session_label} is missing",
                    stream.feature_id
                )
            })?;
            let destination: Option<i64> = database
                .query_row(
                    "SELECT open_ns FROM sessions WHERE calendar_id=?1 AND session_label=?2",
                    params![destination_calendar, session_label],
                    |source| source.get(0),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            let cutoff = destination
                .map(|open| {
                    open.checked_sub(1_000_000_000)
                        .ok_or_else(|| "destination cutoff underflow".to_string())
                })
                .transpose()?;
            let mut candidate_statement = database
                .prepare(
                    "SELECT source_row_id, symbol, event_ns, available_ns FROM reference_rows WHERE feature_id=?1 AND session_label=?2 ORDER BY available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC",
                )
                .map_err(|error| error.to_string())?;
            let mut candidate_rows = candidate_statement
                .query(params![stream.feature_id, session_label])
                .map_err(|error| error.to_string())?;
            let mut newest: Option<(String, i64, i64)> = None;
            let mut newest_eligible: Option<(String, i64, i64)> = None;
            while let Some(candidate) = candidate_rows.next().map_err(|error| error.to_string())? {
                let source_row_id: String = candidate.get(0).map_err(|error| error.to_string())?;
                let symbol: String = candidate.get(1).map_err(|error| error.to_string())?;
                let event_ns: i64 = candidate.get(2).map_err(|error| error.to_string())?;
                let available_ns: i64 = candidate.get(3).map_err(|error| error.to_string())?;
                let evidence_valid = match (&stream.source, &stream.availability_identity) {
                    (
                        ReferenceSource::ProviderBars {
                            symbol: expected_symbol,
                            ..
                        },
                        AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { .. },
                    ) => provider_session_close_reference_evidence_is_valid(
                        expected_symbol,
                        &symbol,
                        event_ns,
                        available_ns,
                        source_close,
                        lag_ns,
                    ),
                    (
                        ReferenceSource::ProviderBars {
                            symbol: expected_symbol,
                            ..
                        },
                        AvailabilityIdentity::ProviderBarClosePlusAssumedLag { .. },
                    ) => provider_bar_close_reference_evidence_is_valid(ProviderBarCloseEvidence {
                        expected_symbol,
                        observed_symbol: &symbol,
                        event_ns,
                        available_ns,
                        source_open,
                        source_close,
                        bar_spec: &stream.bar_spec,
                        lag_ns,
                    }),
                    (
                        ReferenceSource::LocalFile { .. },
                        AvailabilityIdentity::ExplicitColumn { .. },
                    ) => {
                        !symbol.is_empty()
                            && local_file_event_matches_session(
                                event_ns,
                                source_open,
                                source_close,
                                &session_label,
                            )
                            && available_ns >= event_ns
                    }
                    _ => false,
                };
                if !evidence_valid {
                    return Err(format!(
                        "reference {} session/availability evidence is invalid",
                        stream.feature_id
                    ));
                }
                let value = (source_row_id, event_ns, available_ns);
                if newest.is_none() {
                    newest = Some(value.clone());
                }
                if newest_eligible.is_none()
                    && cutoff.zip(destination).is_some_and(|(order_cutoff, open)| {
                        available_by_order_cutoff(available_ns, order_cutoff, open)
                    })
                {
                    newest_eligible = Some(value);
                }
            }
            let newest = newest.ok_or_else(|| {
                format!(
                    "reference {} session {session_label} has no rows",
                    stream.feature_id
                )
            })?;
            let (selected, destination_label, eligible, reason) = match destination {
                None => (newest, None, false, "destination_session_missing"),
                Some(open) => match newest_eligible {
                    Some(selected) => {
                        let fresh = reference_is_fresh(open, selected.2, max_age_ns)?;
                        (
                            selected,
                            Some(session_label.clone()),
                            fresh,
                            if fresh {
                                "eligible_available_by_cutoff"
                            } else {
                                "stale_by_max_age"
                            },
                        )
                    }
                    None => (
                        newest,
                        Some(session_label.clone()),
                        false,
                        "available_after_cutoff",
                    ),
                },
            };
            let (source_row_id, event_ns, available_ns) = selected;
            type EligibilityActualRow = (
                String,
                String,
                Option<String>,
                Option<i64>,
                Option<i64>,
                i64,
                i64,
                i64,
                String,
            );
            let actual: Option<EligibilityActualRow> = database
                .query_row(
                    "SELECT source_row_id, source_session_label, destination_session_label, cutoff_ns, destination_open_ns, selected_event_ns, selected_available_ns, eligible, reason FROM eligibility_actual WHERE feature_id=?1 AND session_label=?2",
                    params![stream.feature_id, session_label],
                    |actual| Ok((actual.get(0)?, actual.get(1)?, actual.get(2)?, actual.get(3)?, actual.get(4)?, actual.get(5)?, actual.get(6)?, actual.get(7)?, actual.get(8)?)),
                )
                .optional()
                .map_err(|error| error.to_string())?;
            let expected = (
                source_row_id,
                session_label.clone(),
                destination_label,
                cutoff,
                destination,
                event_ns,
                available_ns,
                i64::from(eligible),
                reason.to_string(),
            );
            if actual != Some(expected) {
                return Err(format!(
                    "eligibility mapping mismatch for {} {session_label}",
                    stream.feature_id
                ));
            }
            expected_count += 1;
        }
    }
    let actual_count: i64 = database
        .query_row("SELECT COUNT(*) FROM eligibility_actual", [], |row| {
            row.get(0)
        })
        .map_err(|error| error.to_string())?;
    if actual_count != expected_count as i64 {
        return Err("eligibility mapping contains orphan or missing rows".to_string());
    }
    Ok(())
}

pub(super) fn parse_pt_seconds_ns(value: &str) -> Result<i64, String> {
    let seconds = value
        .strip_prefix("PT")
        .and_then(|item| item.strip_suffix('S'))
        .ok_or_else(|| format!("invalid availability lag: {value}"))?
        .parse::<i64>()
        .map_err(|error| format!("invalid availability lag: {error}"))?;
    seconds
        .checked_mul(1_000_000_000)
        .ok_or_else(|| "availability lag overflow".to_string())
}

pub(super) fn available_by_order_cutoff(
    available_time: i64,
    order_cutoff: i64,
    destination_session_open: i64,
) -> bool {
    available_time <= order_cutoff && order_cutoff < destination_session_open
}

pub(crate) fn reference_is_fresh(
    destination_session_open: i64,
    selected_available_time: i64,
    max_age_ns: i64,
) -> Result<bool, String> {
    let age = destination_session_open
        .checked_sub(selected_available_time)
        .ok_or_else(|| "reference_freshness_age_overflow".to_string())?;
    if age < 0 {
        return Err("reference_freshness_age_negative".to_string());
    }
    Ok(age <= max_age_ns)
}

#[cfg(test)]
mod tests {
    use super::{
        provider_bar_close_reference_evidence_is_valid,
        provider_session_close_reference_evidence_is_valid, BarSpec, ProviderBarCloseEvidence,
    };

    #[test]
    fn previous_source_session_survives_holiday_and_rejects_missing_or_late_row() {
        use super::*;
        let fixture = include_str!(
            "../../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
        );
        let mut manifest: MarketDataBundleV3 = serde_json::from_str(fixture).unwrap();
        let stream = &mut manifest.reference_streams[0];
        stream.feature_identity.alignment.session_relation = "previous_source_session".into();
        stream.feature_identity.alignment.carry_policy = "forbidden".into();
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE sessions(calendar_id TEXT, session_label TEXT);
             CREATE TABLE reference_rows(feature_id TEXT, session_label TEXT,
                 source_row_id TEXT, event_ns INTEGER, available_ns INTEGER);",
        ).unwrap();
        for label in ["2024-01-01", "2024-01-02", "2024-01-10"] {
            db.execute("INSERT INTO sessions VALUES (?1,?2)", params![stream.calendar_id, label]).unwrap();
        }
        let open = 9 * 86_400_000_000_000_i64;
        db.execute(
            "INSERT INTO reference_rows VALUES (?1,'2024-01-01','older',0,0),
                 (?1,'2024-01-10','same_day',1,1)",
            params![stream.feature_id],
        ).unwrap();
        let check = || asof_expected_row(stream, &db, "2024-01-10", open);
        assert!(check().unwrap_err().contains("expected 2024-01-02"));
        db.execute(
            "INSERT INTO reference_rows VALUES (?1,'2024-01-02','expected',1,?2)",
            params![stream.feature_id, open],
        ).unwrap();
        assert!(check().unwrap_err().contains("unavailable by cutoff"));
        db.execute("UPDATE reference_rows SET available_ns=1 WHERE source_row_id='expected'", []).unwrap();
        let row = check().unwrap().unwrap();
        assert!(row.eligible);
        assert_eq!(row.source_row_id, "expected");
        assert!(asof_expected_row(stream, &db, "2024-01-11", open)
            .unwrap_err().contains("outside source schedule coverage"));
    }

    fn intraday_spec() -> BarSpec {
        BarSpec {
            aggregation: "time".to_string(),
            step: 1,
            unit: "minute".to_string(),
            price_type: "last".to_string(),
            partial_final_bar_policy: "omit".to_string(),
        }
    }

    fn evidence<'a>(
        spec: &'a BarSpec,
        observed_symbol: &'a str,
        event_ns: i64,
        available_ns: i64,
    ) -> ProviderBarCloseEvidence<'a> {
        ProviderBarCloseEvidence {
            expected_symbol: "BTCUSDT",
            observed_symbol,
            event_ns,
            available_ns,
            source_open: 0,
            source_close: 86_400_000_000_000,
            bar_spec: spec,
            lag_ns: 1_000_000_000,
        }
    }

    #[test]
    fn provider_reference_intraday_same_symbol_uses_each_bar_close() {
        let spec = intraday_spec();
        assert!(provider_bar_close_reference_evidence_is_valid(evidence(
            &spec,
            "BTCUSDT",
            60_000_000_000,
            61_000_000_000,
        )));
    }

    #[test]
    fn provider_reference_daily_still_requires_session_close() {
        assert!(provider_session_close_reference_evidence_is_valid(
            "SPY",
            "SPY",
            86_400_000_000_000,
            86_401_000_000_000,
            86_400_000_000_000,
            1_000_000_000,
        ));
        assert!(!provider_session_close_reference_evidence_is_valid(
            "SPY",
            "SPY",
            60_000_000_000,
            61_000_000_000,
            86_400_000_000_000,
            1_000_000_000,
        ));
    }

    #[test]
    fn provider_reference_intraday_rejects_wrong_symbol() {
        let spec = intraday_spec();
        assert!(!provider_bar_close_reference_evidence_is_valid(evidence(
            &spec,
            "ETHUSDT",
            60_000_000_000,
            61_000_000_000,
        )));
    }

    #[test]
    fn provider_reference_intraday_rejects_wrong_lag() {
        let spec = intraday_spec();
        assert!(!provider_bar_close_reference_evidence_is_valid(evidence(
            &spec,
            "BTCUSDT",
            60_000_000_000,
            62_000_000_000,
        )));
    }

    #[test]
    fn provider_reference_intraday_rejects_unaligned_bar_close() {
        let spec = intraday_spec();
        assert!(!provider_bar_close_reference_evidence_is_valid(evidence(
            &spec,
            "BTCUSDT",
            30_000_000_000,
            31_000_000_000,
        )));
    }
}
