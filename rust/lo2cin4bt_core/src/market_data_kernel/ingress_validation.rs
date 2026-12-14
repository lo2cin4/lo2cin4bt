use super::*;

pub fn materialize_execution_timeline_from_ingress(
    input: MarketDataIngressTimelineInput,
) -> Result<MarketDataIngressTimelineResult, String> {
    if input.schema_version != "market_data_ingress_timeline_request.v1"
        || !matches!(
            input.connector_id.as_str(),
            "csv_rust_v1" | "parquet_rust_v1" | "coinbase_rust_v1" | "binance_rust_v1"
        )
    {
        return Err("market_data_ingress_timeline_contract_invalid".to_string());
    }
    if input.batch_rows == 0 || input.batch_rows > MAX_BATCH_ROWS {
        return Err("market_data_ingress_timeline_batch_rows_invalid".to_string());
    }
    if !is_lower_hex_64(&input.ingress_artifact_hash) || !is_lower_hex_64(&input.source_hash) {
        return Err("market_data_ingress_timeline_identity_invalid".to_string());
    }
    let actual_ingress_hash = sha256_file(Path::new(&input.ingress_path))?;
    if actual_ingress_hash != input.ingress_artifact_hash {
        return Err("market_data_ingress_timeline_ingress_hash_mismatch".to_string());
    }
    let resolver = ExecutionTimeResolver::new(
        &input.execution_stream,
        &input.session_model,
        &input.session_window_authority,
    )?;

    let ingress = open_preflighted_parquet_with_id(
        Path::new(&input.ingress_path),
        "market_data_ingress_timeline",
    )
    .map_err(|error| format!("market_data_ingress_timeline_ingress_unavailable: {error}"))?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(ingress)
        .map_err(|error| format!("market_data_ingress_timeline_ingress_invalid: {error}"))?;
    validate_parquet_row_group_budgets_with_id(
        builder.metadata().row_groups(),
        "market_data_ingress_timeline",
    )?;
    validate_execution_ingress_schema(builder.schema().fields())?;
    let reader = builder
        .with_batch_size(input.batch_rows)
        .build()
        .map_err(|error| format!("market_data_ingress_timeline_ingress_invalid: {error}"))?;
    let mut symbol_timelines: BTreeMap<String, Vec<(String, i64, i64, ResolvedExecutionTime)>> =
        BTreeMap::new();
    for batch in reader {
        let batch = batch
            .map_err(|error| format!("market_data_ingress_timeline_ingress_invalid: {error}"))?;
        if batch.num_rows() == 0 || batch.num_rows() > input.batch_rows {
            return Err("market_data_ingress_timeline_batch_invalid".to_string());
        }
        if batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES {
            return Err("market_data_ingress_timeline_decoded_batch_limit_exceeded".to_string());
        }
        let symbols = timeline_string_column(&batch, "symbol")?;
        let labels = timeline_string_column(&batch, "session_label")?;
        let event_timestamps = timeline_timestamp_column(&batch, "event_timestamp")?;
        let available_timestamps = timeline_timestamp_column(&batch, "available_timestamp")?;
        for row in 0..batch.num_rows() {
            let symbol = symbols.value(row).to_string();
            let raw_label = labels.value(row);
            let raw_event = event_timestamps.value(row);
            let raw_available = available_timestamps.value(row);
            let resolved = resolver.resolve(raw_label, raw_event)?;
            if raw_label != resolved.session_label
                || raw_event != resolved.event_ns
                || raw_available != resolved.available_ns
            {
                return Err("market_data_ingress_timeline_source_lifecycle_mismatch".to_string());
            }
            symbol_timelines.entry(symbol).or_default().push((
                raw_label.to_string(),
                raw_event,
                raw_available,
                resolved,
            ));
        }
    }
    let mut timelines = symbol_timelines.values();
    let canonical_timeline = timelines
        .next()
        .ok_or_else(|| "market_data_ingress_timeline_empty".to_string())?;
    if canonical_timeline.is_empty() {
        return Err("market_data_ingress_timeline_empty".to_string());
    }
    if timelines.any(|timeline| timeline != canonical_timeline) {
        return Err("market_data_ingress_timeline_symbol_lifecycle_mismatch".to_string());
    }
    let rows = canonical_timeline
        .iter()
        .enumerate()
        .map(|(sequence, (_, _, _, resolved))| {
            Ok(json!({
                "external_execution_sequence": sequence,
                "session_label": resolved.session_label,
                "bar_open_timestamp": format_utc_timestamp(resolved.bar_open_ns)?,
                "bar_close_timestamp": format_utc_timestamp(resolved.bar_close_ns)?,
                "available_timestamp": format_utc_timestamp(resolved.available_ns)?,
            }))
        })
        .collect::<Result<Vec<_>, String>>()?;
    Ok(MarketDataIngressTimelineResult {
        schema_version: "market_data_ingress_timeline_result.v1".to_string(),
        row_count: rows.len(),
        rows,
        session_window_authority: json!({
            "calendar_id": input.session_window_authority.calendar_id,
            "rules_version": input.session_window_authority.rules_version,
            "logical_rows_hash": input.session_window_authority.logical_rows_hash,
        }),
    })
}

pub fn validate_reference_ingress_artifact(
    input: ReferenceIngressValidationInput,
) -> Result<ReferenceIngressValidationResult, String> {
    let expected_connector_id = if input.expected_connector_id.is_empty() {
        input.connector_id.as_str()
    } else {
        input.expected_connector_id.as_str()
    };
    let expected_provider_id = if input.expected_provider_id.is_empty() {
        if expected_connector_id == "csv_rust_v1" {
            "csv"
        } else {
            "parquet"
        }
    } else {
        input.expected_provider_id.as_str()
    };
    let expected_result_schema_version = if input.expected_result_schema_version.is_empty() {
        if expected_connector_id == "csv_rust_v1" {
            "csv_market_data_ingress_result.v1"
        } else {
            "parquet_market_data_ingress_result.v1"
        }
    } else {
        input.expected_result_schema_version.as_str()
    };
    if input.schema_version != "reference_ingress_validation_request.v1"
        || input.connector_id != expected_connector_id
        || !matches!(expected_connector_id, "csv_rust_v1" | "parquet_rust_v1")
        || input.expected_stream_role != "reference"
        || input.expected_feature_id.is_empty()
        || input.expected_source_path.is_empty()
        || input.expected_source_calendar_id.is_empty()
        || input.expected_timezone.is_empty()
        || input.expected_columns.as_object().is_none()
        || input.expected_availability_identity.as_object().is_none()
        || input.batch_rows == 0
        || input.batch_rows > MAX_BATCH_ROWS
    {
        return Err("reference_ingress_validation_contract_invalid".to_string());
    }
    let result = input
        .result
        .as_object()
        .ok_or_else(|| "reference_ingress_result_invalid".to_string())?;
    if result.get("schema_version").and_then(Value::as_str) != Some(expected_result_schema_version)
        || result.get("connector_id").and_then(Value::as_str) != Some(expected_connector_id)
        || result.get("transport").and_then(Value::as_str) != Some("arrow_record_batch")
        || result.get("output_contract").and_then(Value::as_str)
            != Some("market_data_ingress_batch.v1")
    {
        return Err("reference_ingress_result_header_invalid".to_string());
    }
    let ingress_path = result
        .get("ingress_path")
        .and_then(Value::as_str)
        .ok_or_else(|| "reference_ingress_result_header_invalid".to_string())?;
    let declared_artifact_hash = result
        .get("ingress_artifact_hash")
        .and_then(Value::as_str)
        .filter(|value| is_lower_hex_64(value))
        .ok_or_else(|| "reference_ingress_result_header_invalid".to_string())?;
    if sha256_file(Path::new(ingress_path))? != declared_artifact_hash {
        return Err("reference_ingress_artifact_hash_mismatch".to_string());
    }
    let batches = result
        .get("batches")
        .and_then(Value::as_array)
        .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
    let declared_batch_count = result
        .get("batch_count")
        .and_then(Value::as_u64)
        .and_then(|value| usize::try_from(value).ok())
        .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
    if batches.is_empty() || declared_batch_count != batches.len() {
        return Err("reference_ingress_batch_header_invalid".to_string());
    }
    for (sequence, raw_batch) in batches.iter().enumerate() {
        let batch_header = raw_batch
            .as_object()
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let payload = batch_header
            .get("payload")
            .and_then(Value::as_object)
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let feature_id = payload
            .get("feature_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        if batch_header.get("stream_role").and_then(Value::as_str) != Some("reference")
            || batch_header.get("sequence").and_then(Value::as_u64) != Some(sequence as u64)
            || payload.get("kind").and_then(Value::as_str) != Some("scalar_reference_rows")
        {
            return Err("reference_ingress_batch_header_invalid".to_string());
        }
        if feature_id != input.expected_feature_id
            || batch_header.get("source_id").and_then(Value::as_str)
                != Some(input.expected_feature_id.as_str())
        {
            return Err("reference_ingress_identity_mismatch".to_string());
        }
        validate_reference_ingress_metadata(batch_header, &input)?;
    }
    let preflighted_file =
        open_preflighted_parquet_with_id(Path::new(ingress_path), "reference_ingress")
            .map_err(|error| format!("reference_ingress_artifact_unavailable: {error}"))?;
    let reader_metadata = parquet::arrow::arrow_reader::ArrowReaderMetadata::load(
        &preflighted_file,
        parquet::arrow::arrow_reader::ArrowReaderOptions::default(),
    )
    .map_err(|error| format!("reference_ingress_parquet_invalid: {error}"))?;
    validate_parquet_row_group_budgets_with_id(
        reader_metadata.metadata().row_groups(),
        "reference_ingress",
    )?;
    validate_reference_ingress_schema(reader_metadata.schema().fields())?;
    if reader_metadata.metadata().num_row_groups() != batches.len() {
        return Err("reference_ingress_batch_row_group_mismatch".to_string());
    }
    let expected_columns = [
        "feature_id",
        "symbol",
        "value",
        "event_timestamp",
        "available_timestamp",
        "source_session_label",
        "source_row_id",
    ];
    let mut total_rows = 0usize;
    let mut seen_row_ids = BTreeSet::new();
    let mut previous_order: Option<(i64, String)> = None;
    for (sequence, raw_batch) in batches.iter().enumerate() {
        let batch_header = raw_batch
            .as_object()
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let row_count = batch_header
            .get("row_count")
            .and_then(Value::as_u64)
            .and_then(|value| usize::try_from(value).ok())
            .filter(|value| *value > 0 && *value <= input.batch_rows)
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let payload = batch_header
            .get("payload")
            .and_then(Value::as_object)
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let columns = payload
            .get("columns")
            .and_then(Value::as_array)
            .and_then(|values| values.iter().map(Value::as_str).collect::<Option<Vec<_>>>())
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        let feature_id = payload
            .get("feature_id")
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| "reference_ingress_batch_header_invalid".to_string())?;
        if batch_header.get("schema_version").and_then(Value::as_str)
            != Some("market_data_ingress_batch.v1")
            || batch_header.get("contract_id").and_then(Value::as_str)
                != Some("lo2cin4bt.market_data_ingress_batch.v1")
            || batch_header.get("stream_role").and_then(Value::as_str) != Some("reference")
            || batch_header.get("provider_id").and_then(Value::as_str) != Some(expected_provider_id)
            || batch_header.get("connector_id").and_then(Value::as_str)
                != Some(expected_connector_id)
            || batch_header.get("transport").and_then(Value::as_str) != Some("arrow_record_batch")
            || batch_header.get("sequence").and_then(Value::as_u64) != Some(sequence as u64)
            || payload.get("kind").and_then(Value::as_str) != Some("scalar_reference_rows")
            || columns != expected_columns
        {
            return Err("reference_ingress_batch_header_invalid".to_string());
        }
        if feature_id != input.expected_feature_id
            || batch_header.get("source_id").and_then(Value::as_str)
                != Some(input.expected_feature_id.as_str())
        {
            return Err("reference_ingress_identity_mismatch".to_string());
        }
        validate_reference_ingress_metadata(batch_header, &input)?;
        let progress = batch_header
            .get("progress")
            .and_then(Value::as_object)
            .ok_or_else(|| "reference_ingress_progress_invalid".to_string())?;
        if progress
            .get("rows_completed_semantics")
            .and_then(Value::as_str)
            != Some("batch_completed")
            || progress.get("rows_completed").and_then(Value::as_u64) != Some(row_count as u64)
            || progress.get("pages_completed").and_then(Value::as_u64)
                != Some((sequence + 1) as u64)
            || progress.get("source_unit_kind").and_then(Value::as_str) != Some("file_chunk")
            || progress.get("source_unit_ordinal").and_then(Value::as_u64)
                != Some((sequence + 1) as u64)
        {
            return Err("reference_ingress_progress_invalid".to_string());
        }
        let batch_file = preflighted_file
            .try_clone()
            .map_err(|error| format!("reference_ingress_artifact_unavailable: {error}"))?;
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            batch_file,
            reader_metadata.clone(),
        )
        .with_row_groups(vec![sequence])
        .with_batch_size(row_count)
        .build()
        .map_err(|error| format!("reference_ingress_parquet_invalid: {error}"))?;
        let physical = reader
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| format!("reference_ingress_parquet_invalid: {error}"))?;
        if physical.len() != 1 || physical[0].num_rows() != row_count {
            return Err("reference_ingress_batch_row_group_mismatch".to_string());
        }
        let record_batch = &physical[0];
        if record_batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES {
            return Err("reference_ingress_decoded_batch_limit_exceeded".to_string());
        }
        let actual_logical_hash =
            logical_record_batch_hash(record_batch, reference_ingress_logical_fields())?;
        if batch_header.get("source_hash").and_then(Value::as_str)
            != Some(actual_logical_hash.as_str())
        {
            return Err("reference_ingress_logical_rows_hash_mismatch".to_string());
        }
        validate_reference_ingress_rows(
            record_batch,
            &input.expected_feature_id,
            &mut seen_row_ids,
            &mut previous_order,
        )?;
        total_rows += row_count;
    }
    if result.get("row_count").and_then(Value::as_u64) != Some(total_rows as u64) {
        return Err("reference_ingress_row_count_mismatch".to_string());
    }
    Ok(ReferenceIngressValidationResult {
        schema_version: "reference_ingress_validation_result.v1".to_string(),
        status: "valid".to_string(),
        stream_role: "reference".to_string(),
        row_count: total_rows,
        batch_count: batches.len(),
    })
}

pub(super) fn validate_reference_ingress_metadata(
    batch_header: &serde_json::Map<String, Value>,
    input: &ReferenceIngressValidationInput,
) -> Result<(), String> {
    let metadata = batch_header
        .get("reference_metadata")
        .and_then(Value::as_object)
        .ok_or_else(|| "reference_ingress_metadata_invalid".to_string())?;
    let source = metadata
        .get("source")
        .and_then(Value::as_object)
        .ok_or_else(|| "reference_ingress_metadata_invalid".to_string())?;
    let availability = metadata
        .get("availability_identity")
        .and_then(Value::as_object)
        .ok_or_else(|| "reference_ingress_metadata_invalid".to_string())?;
    let expected_columns = input
        .expected_columns
        .as_object()
        .ok_or_else(|| "reference_ingress_validation_contract_invalid".to_string())?;
    if source.get("kind").and_then(Value::as_str) != Some("local_file")
        || source.get("path").and_then(Value::as_str) != Some(input.expected_source_path.as_str())
        || source.get("event_time_column").and_then(Value::as_str)
            != expected_columns
                .get("event_timestamp")
                .and_then(Value::as_str)
        || source.get("available_time_column").and_then(Value::as_str)
            != expected_columns
                .get("available_timestamp")
                .and_then(Value::as_str)
        || metadata.get("source_calendar_id").and_then(Value::as_str)
            != Some(input.expected_source_calendar_id.as_str())
        || metadata.get("timezone").and_then(Value::as_str)
            != Some(input.expected_timezone.as_str())
        || metadata.get("columns") != Some(&input.expected_columns)
        || metadata.get("availability_identity") != Some(&input.expected_availability_identity)
    {
        return Err("reference_ingress_identity_mismatch".to_string());
    }
    if availability.get("model").and_then(Value::as_str) != Some("explicit_column")
        || availability.get("event_time_field").and_then(Value::as_str) != Some("event_timestamp")
        || availability
            .get("available_time_field")
            .and_then(Value::as_str)
            != Some("available_timestamp")
    {
        return Err("reference_ingress_metadata_invalid".to_string());
    }
    Ok(())
}

pub(super) fn validate_reference_ingress_rows(
    batch: &RecordBatch,
    feature_id: &str,
    seen_row_ids: &mut BTreeSet<String>,
    previous_order: &mut Option<(i64, String)>,
) -> Result<(), String> {
    let features = timeline_string_column(batch, "feature_id")?;
    let row_ids = timeline_string_column(batch, "source_row_id")?;
    let events = timeline_timestamp_column(batch, "event_timestamp")?;
    let available = timeline_timestamp_column(batch, "available_timestamp")?;
    let values = batch
        .column_by_name("value")
        .and_then(|array| array.as_any().downcast_ref::<Float64Array>())
        .ok_or_else(|| "reference_ingress_parquet_schema_invalid".to_string())?;
    for row in 0..batch.num_rows() {
        let row_id = row_ids.value(row).to_string();
        let event = events.value(row);
        if features.value(row) != feature_id
            || !values.value(row).is_finite()
            || available.value(row) < event
            || !seen_row_ids.insert(row_id.clone())
            || previous_order
                .as_ref()
                .is_some_and(|previous| (event, row_id.clone()) <= *previous)
        {
            return Err("reference_ingress_rows_invalid".to_string());
        }
        *previous_order = Some((event, row_id));
    }
    Ok(())
}

pub(super) fn validate_reference_ingress_schema(fields: &Fields) -> Result<(), String> {
    let expected = [
        ("feature_id", DataType::Utf8),
        ("symbol", DataType::Utf8),
        ("value", DataType::Float64),
        (
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ),
        (
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ),
        ("source_session_label", DataType::Utf8),
        ("source_row_id", DataType::Utf8),
    ];
    if fields.len() != expected.len()
        || fields.iter().zip(expected).any(|(actual, expected)| {
            actual.name() != expected.0 || actual.data_type() != &expected.1 || actual.is_nullable()
        })
    {
        return Err("reference_ingress_parquet_schema_invalid".to_string());
    }
    Ok(())
}

pub(super) fn reference_ingress_logical_fields() -> Vec<LogicalField> {
    vec![
        LogicalField {
            name: "feature_id".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "feature_identity".to_string(),
        },
        LogicalField {
            name: "symbol".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "instrument_identity".to_string(),
        },
        LogicalField {
            name: "value".to_string(),
            arrow_type: "float64".to_string(),
            nullable: false,
            semantic_role: "feature_value".to_string(),
        },
        LogicalField {
            name: "event_timestamp".to_string(),
            arrow_type: "timestamp_ns_utc".to_string(),
            nullable: false,
            semantic_role: "event_time".to_string(),
        },
        LogicalField {
            name: "available_timestamp".to_string(),
            arrow_type: "timestamp_ns_utc".to_string(),
            nullable: false,
            semantic_role: "available_time".to_string(),
        },
        LogicalField {
            name: "source_session_label".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "official_session_label".to_string(),
        },
        LogicalField {
            name: "source_row_id".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "row_identity".to_string(),
        },
    ]
}

pub(crate) fn read_verified_session_window_authority(
    authority: &SessionWindowAuthorityInput,
) -> Result<BTreeMap<String, (i64, i64)>, String> {
    use crate::static_exchange_calendars::xbsp;
    if authority.calendar_id == "XBSP" && authority.rules_version != xbsp::VERSION {
        return Err("XBSP session authority rules version differs".into());
    }
    if !is_lower_hex_64(&authority.logical_rows_hash) {
        return Err("market_data_ingress_timeline_session_hash_invalid".to_string());
    }
    let file = open_preflighted_parquet_with_id(
        Path::new(&authority.table_path),
        "session_window_authority",
    )
    .map_err(|error| {
        format!("market_data_ingress_timeline_session_table_unavailable: {error}")
    })?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)
        .map_err(|error| format!("market_data_ingress_timeline_session_table_invalid: {error}"))?;
    validate_parquet_row_group_budgets_with_id(
        builder.metadata().row_groups(),
        "session_window_authority",
    )?;
    let row_count = usize::try_from(builder.metadata().file_metadata().num_rows())
        .map_err(|_| "market_data_ingress_timeline_session_row_count_invalid".to_string())?;
    if row_count == 0 || row_count > MAX_ROWS_PER_TABLE {
        return Err("market_data_ingress_timeline_session_row_count_invalid".to_string());
    }
    let fields = vec![
        LogicalField {
            name: "calendar_id".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "calendar_identity".to_string(),
        },
        LogicalField {
            name: "session_label".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "official_session_label".to_string(),
        },
        LogicalField {
            name: "open_timestamp".to_string(),
            arrow_type: "timestamp_ns_utc".to_string(),
            nullable: false,
            semantic_role: "session_open".to_string(),
        },
        LogicalField {
            name: "close_timestamp".to_string(),
            arrow_type: "timestamp_ns_utc".to_string(),
            nullable: false,
            semantic_role: "session_close".to_string(),
        },
        LogicalField {
            name: "session_kind".to_string(),
            arrow_type: "utf8".to_string(),
            nullable: false,
            semantic_role: "session_kind".to_string(),
        },
    ];
    let spec = TableSpec {
        source_derivation_input: None,
        stock_price_basis_policy: None,
        table_id: format!("session_windows.{}", authority.calendar_id),
        role: "session_windows".to_string(),
        transport: "parquet".to_string(),
        path: authority.table_path.clone(),
        row_count,
        ordered_fields: fields,
        logical_rows_hash_algorithm: LOGICAL_ROW_HASH_ALGORITHM.to_string(),
        logical_rows_hash: authority.logical_rows_hash.clone(),
    };
    validate_arrow_schema(builder.schema().fields(), &spec)?;
    let reader = builder
        .with_batch_size(MAX_BATCH_ROWS)
        .build()
        .map_err(|error| format!("market_data_ingress_timeline_session_table_invalid: {error}"))?;
    let mut hasher = Sha256::new();
    start_logical_row_hash(&mut hasher, &spec)?;
    let mut sessions: BTreeMap<String, (i64, i64)> = BTreeMap::new();
    let mut actual_rows = 0usize;
    for batch in reader {
        let batch = batch.map_err(|error| {
            format!("market_data_ingress_timeline_session_table_invalid: {error}")
        })?;
        if batch.get_array_memory_size() > MAX_DECODED_BATCH_BYTES {
            return Err("market_data_ingress_timeline_session_batch_limit_exceeded".to_string());
        }
        validate_arrow_schema(batch.schema_ref().fields(), &spec)?;
        for row in 0..batch.num_rows() {
            hash_logical_row(&mut hasher, &batch, row, &spec)?;
            let calendar = required_string(&batch, row, &spec, "calendar_id")?;
            if calendar != authority.calendar_id {
                return Err("market_data_ingress_timeline_session_calendar_mismatch".to_string());
            }
            let label = required_string(&batch, row, &spec, "session_label")?.to_string();
            let open = required_timestamp(&batch, row, &spec, "open_timestamp")?;
            let close = required_timestamp(&batch, row, &spec, "close_timestamp")?;
            if calendar == "XBSP" {
                xbsp::validate_session(
                    &label, open, close, required_string(&batch, row, &spec, "session_kind")?,
                    sessions.last_key_value().map(|(key, _)| key.as_str()),
                )?;
            }
            if close <= open || sessions.insert(label, (open, close)).is_some() {
                return Err("market_data_ingress_timeline_session_rows_invalid".to_string());
            }
            actual_rows += 1;
        }
    }
    if actual_rows != row_count {
        return Err("market_data_ingress_timeline_session_row_count_mismatch".to_string());
    }
    let actual_hash = format!("{:x}", hasher.finalize());
    if actual_hash != authority.logical_rows_hash {
        return Err("market_data_ingress_timeline_session_hash_mismatch".to_string());
    }
    Ok(sessions)
}

pub(super) fn validate_execution_ingress_schema(fields: &Fields) -> Result<(), String> {
    let expected = [
        ("source_row_id", DataType::Utf8),
        ("execution_stream_id", DataType::Utf8),
        ("symbol", DataType::Utf8),
        ("session_label", DataType::Utf8),
        (
            "event_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ),
        (
            "available_timestamp",
            DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())),
        ),
        ("open", DataType::Float64),
        ("high", DataType::Float64),
        ("low", DataType::Float64),
        ("close", DataType::Float64),
        ("volume", DataType::Float64),
    ];
    if fields.len() != expected.len()
        || fields.iter().zip(expected).any(|(actual, expected)| {
            actual.name() != expected.0 || actual.data_type() != &expected.1 || actual.is_nullable()
        })
    {
        return Err("market_data_ingress_timeline_ingress_schema_invalid".to_string());
    }
    Ok(())
}

pub(super) fn timeline_string_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a StringArray, String> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<StringArray>())
        .ok_or_else(|| format!("market_data_ingress_timeline_ingress_schema_invalid: {name}"))
}

pub(super) fn timeline_timestamp_column<'a>(
    batch: &'a RecordBatch,
    name: &str,
) -> Result<&'a TimestampNanosecondArray, String> {
    batch
        .column_by_name(name)
        .and_then(|array| array.as_any().downcast_ref::<TimestampNanosecondArray>())
        .ok_or_else(|| format!("market_data_ingress_timeline_ingress_schema_invalid: {name}"))
}

pub(super) fn required_json_text<'a>(value: &'a Value, field: &str) -> Result<&'a str, String> {
    value
        .get(field)
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
        .ok_or_else(|| format!("market_data_ingress_timeline_contract_invalid: {field}"))
}

pub(super) fn sha256_file(path: &Path) -> Result<String, String> {
    sha256_file_with_checkpoint(path, &mut || Ok(()))
}

pub(super) fn sha256_file_with_checkpoint(path: &Path, checkpoint: &mut dyn FnMut() -> Result<(), String>) -> Result<String, String> {
    let mut file = File::open(path)
        .map_err(|error| format!("market_data_ingress_timeline_ingress_unavailable: {error}"))?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 64 * 1024];
    loop {
        checkpoint()?;
        let read = file.read(&mut buffer).map_err(|error| {
            format!("market_data_ingress_timeline_ingress_read_failed: {error}")
        })?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(format!("{:x}", hasher.finalize()))
}

pub(super) fn format_utc_timestamp(ns: i64) -> Result<String, String> {
    DateTime::<Utc>::from_timestamp(
        ns.div_euclid(1_000_000_000),
        ns.rem_euclid(1_000_000_000) as u32,
    )
    .map(|timestamp| timestamp.to_rfc3339_opts(SecondsFormat::AutoSi, true))
    .ok_or_else(|| "market_data_ingress_timeline_timestamp_out_of_range".to_string())
}
