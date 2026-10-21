use super::*;

pub(super) fn safe_bundle_path(root: &Path, relative: &str) -> Result<PathBuf, String> {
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
    let canonical = root
        .join(relative_path)
        .canonicalize()
        .map_err(|error| format!("table path cannot be resolved: {relative}: {error}"))?;
    if !canonical.starts_with(root) || !canonical.is_file() {
        return Err(format!("table path escapes bundle root: {relative}"));
    }
    Ok(canonical)
}

pub(super) fn validate_arrow_schema(fields: &Fields, spec: &TableSpec) -> Result<(), String> {
    if fields.len() != spec.ordered_fields.len() {
        return Err(format!("{} Arrow field count mismatch", spec.table_id));
    }
    for (actual, expected) in fields.iter().zip(&spec.ordered_fields) {
        if actual.name() != &expected.name
            || actual.is_nullable() != expected.nullable
            || actual.data_type() != &expected_arrow_type(&expected.arrow_type)?
        {
            return Err(format!(
                "{} Arrow field {} type/order/nullability mismatch",
                spec.table_id, expected.name
            ));
        }
    }
    Ok(())
}

pub(super) fn expected_arrow_type(value: &str) -> Result<DataType, String> {
    match value {
        "utf8" => Ok(DataType::Utf8),
        "timestamp_ns_utc" => Ok(DataType::Timestamp(
            TimeUnit::Nanosecond,
            Some("UTC".into()),
        )),
        "float64" => Ok(DataType::Float64),
        "int64" => Ok(DataType::Int64),
        "bool" => Ok(DataType::Boolean),
        _ => Err(format!("unsupported Arrow logical type: {value}")),
    }
}

pub(super) fn required_string<'a>(
    batch: &'a RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<&'a str, String> {
    let index = field_index(spec, name)?;
    if batch.column(index).is_null(row) {
        return Err(format!("{}.{} cannot be null", spec.table_id, name));
    }
    string_value(batch.column(index).as_ref(), row, name)
}

pub(super) fn optional_string(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<Option<String>, String> {
    let index = field_index(spec, name)?;
    if batch.column(index).is_null(row) {
        return Ok(None);
    }
    Ok(Some(
        string_value(batch.column(index).as_ref(), row, name)?.to_string(),
    ))
}

pub(super) fn required_timestamp(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<i64, String> {
    let index = field_index(spec, name)?;
    if batch.column(index).is_null(row) {
        return Err(format!("{}.{} cannot be null", spec.table_id, name));
    }
    timestamp_value(batch.column(index).as_ref(), row, name)
}

pub(super) fn optional_timestamp(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<Option<i64>, String> {
    let index = field_index(spec, name)?;
    if batch.column(index).is_null(row) {
        return Ok(None);
    }
    Ok(Some(timestamp_value(
        batch.column(index).as_ref(),
        row,
        name,
    )?))
}

pub(super) fn ohlcv_less_than(actual: f64, minimum: f64) -> bool {
    if !actual.is_finite() || !minimum.is_finite() {
        return true;
    }
    let scale = actual.abs().max(minimum.abs());
    let spacing = if scale == 0.0 {
        f64::from_bits(1)
    } else {
        f64::from_bits(scale.to_bits() + 1) - scale
    };
    minimum - actual > 8.0 * spacing
}

pub(super) fn required_float(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<f64, String> {
    let index = field_index(spec, name)?;
    let value = float_value(batch.column(index).as_ref(), row, name)?;
    if value.is_finite() {
        Ok(value)
    } else {
        Err(format!("{}.{} must be finite", spec.table_id, name))
    }
}

pub(super) fn required_bool(
    batch: &RecordBatch,
    row: usize,
    spec: &TableSpec,
    name: &str,
) -> Result<bool, String> {
    let index = field_index(spec, name)?;
    bool_value(batch.column(index).as_ref(), row, name)
}

pub(super) fn validate_scoped_order(
    last: &mut BTreeMap<String, (i64, String)>,
    scope: String,
    time: i64,
    identity: &str,
    table_id: &str,
) -> Result<(), String> {
    let current = (time, identity.to_string());
    if last
        .get(&scope)
        .is_some_and(|previous| previous >= &current)
    {
        return Err(format!(
            "{table_id} contains duplicate or out-of-order rows"
        ));
    }
    last.insert(scope, current);
    Ok(())
}

pub(super) fn session_sort_key(value: &str) -> Result<i64, String> {
    DateTime::parse_from_rfc3339(&format!("{value}T00:00:00Z"))
        .map_err(|error| format!("invalid session label {value}: {error}"))?
        .timestamp_nanos_opt()
        .ok_or_else(|| format!("session label {value} is outside timestamp range"))
}

pub(super) fn insert_unique_row_id(
    database: &Connection,
    table_id: &str,
    row_id: &str,
) -> Result<(), String> {
    validate_nfc(row_id)?;
    if row_id.len() > 512 {
        return Err(format!("{table_id} source_row_id exceeds 512 UTF-8 bytes"));
    }
    database
        .prepare_cached("INSERT INTO row_identities(table_id, source_row_id) VALUES (?1, ?2)")
        .and_then(|mut statement| statement.execute(params![table_id, row_id]))
        .map(|_| ())
        .map_err(|error| evidence_sqlite_error(error, &format!("{table_id} contains duplicate source_row_id")))
}

pub(super) fn evidence_sqlite_error(error: rusqlite::Error, context: &str) -> String {
    if matches!(&error, rusqlite::Error::SqliteFailure(failure, _)
        if failure.code == rusqlite::ffi::ErrorCode::DiskFull)
    {
        return "scratch_resource_limit: evidence database exhausted its bounded disk quota or scratch filesystem capacity".to_string();
    }
    format!("{context}: {error}")
}

pub(super) fn evidence_scratch_page_budget(declared_rows: usize) -> Result<usize, String> {
    let bytes = declared_rows.checked_mul(SQLITE_EVIDENCE_BYTES_PER_ROW)
        .ok_or_else(|| "scratch_resource_limit: declared evidence size overflows".to_string())?;
    let pages = bytes.div_ceil(SQLITE_PAGE_SIZE).max(SQLITE_MIN_PAGE_COUNT);
    if pages > SQLITE_MAX_PAGE_COUNT {
        return Err("scratch_resource_limit: declared evidence exceeds the supported 8 GiB scratch disk budget".to_string());
    }
    Ok(pages)
}

pub(super) fn prepare_evidence_database(
    database: &Connection,
    max_page_count: usize,
) -> Result<(), String> {
    if max_page_count == 0 || max_page_count > SQLITE_MAX_PAGE_COUNT {
        return Err("SQLite scratch page quota is outside the supported range".to_string());
    }
    database
        .pragma_update(None, "page_size", SQLITE_PAGE_SIZE as i64)
        .map_err(|error| error.to_string())?;
    database
        .pragma_update(None, "max_page_count", max_page_count as i64)
        .map_err(|error| error.to_string())?;
    database
        .execute_batch(
            "PRAGMA journal_mode=OFF;
             PRAGMA synchronous=OFF;
             PRAGMA temp_store=FILE;
             PRAGMA locking_mode=EXCLUSIVE;
             PRAGMA mmap_size=0;
             PRAGMA cache_size=-2048;
             CREATE TABLE row_identities(table_id TEXT COLLATE BINARY NOT NULL, source_row_id TEXT COLLATE BINARY NOT NULL, PRIMARY KEY(table_id, source_row_id)) STRICT, WITHOUT ROWID;
             CREATE TABLE execution_rows(source_row_id TEXT COLLATE BINARY NOT NULL PRIMARY KEY, stream_id TEXT COLLATE BINARY NOT NULL, symbol TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, event_ns INTEGER NOT NULL, available_ns INTEGER NOT NULL, sequence INTEGER NOT NULL, open_price REAL NOT NULL, close_price REAL NOT NULL, volume REAL NOT NULL) STRICT, WITHOUT ROWID;
             CREATE INDEX execution_sequence ON execution_rows(stream_id COLLATE BINARY, symbol COLLATE BINARY, sequence DESC);
             CREATE TABLE sessions(calendar_id TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, open_ns INTEGER NOT NULL, close_ns INTEGER NOT NULL, PRIMARY KEY(calendar_id, session_label)) STRICT, WITHOUT ROWID;
             CREATE TABLE reference_rows(feature_id TEXT COLLATE BINARY NOT NULL, symbol TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, source_row_id TEXT COLLATE BINARY NOT NULL, event_ns INTEGER NOT NULL, available_ns INTEGER NOT NULL, PRIMARY KEY(feature_id, session_label, source_row_id)) STRICT, WITHOUT ROWID;
             CREATE INDEX reference_selection ON reference_rows(feature_id COLLATE BINARY, session_label COLLATE BINARY, available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC);
             CREATE INDEX reference_asof_selection ON reference_rows(feature_id COLLATE BINARY, available_ns DESC, event_ns DESC, source_row_id COLLATE BINARY ASC, session_label COLLATE BINARY);
             CREATE TABLE eligibility_actual(feature_id TEXT COLLATE BINARY NOT NULL, session_label TEXT COLLATE BINARY NOT NULL, source_session_label TEXT COLLATE BINARY NOT NULL, source_row_id TEXT COLLATE BINARY NOT NULL, destination_session_label TEXT COLLATE BINARY, cutoff_ns INTEGER, destination_open_ns INTEGER, selected_event_ns INTEGER NOT NULL, selected_available_ns INTEGER NOT NULL, eligible INTEGER NOT NULL CHECK(eligible IN (0, 1)), reason TEXT COLLATE BINARY NOT NULL, PRIMARY KEY(feature_id, session_label)) STRICT, WITHOUT ROWID;",
        )
        .map_err(|error| error.to_string())?;
    let page_size: i64 = database
        .query_row("PRAGMA page_size", [], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    let max_pages: i64 = database
        .query_row("PRAGMA max_page_count", [], |row| row.get(0))
        .map_err(|error| error.to_string())?;
    if page_size != SQLITE_PAGE_SIZE as i64 || max_pages != max_page_count as i64 {
        return Err("SQLite scratch resource limits were not applied".to_string());
    }
    Ok(())
}
