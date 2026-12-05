//! Exact symbol/time lookup with a bounded SQLite cache and shared row storage.
use super::*;
use crate::computed_fields::RowHistory;
use rusqlite::Connection;

fn disk_error(error: impl std::fmt::Display) -> String {
    format!("execution_index_resource_error: {error}")
}

pub(super) struct DiskExecutionIndex {
    connection: Connection,
    _directory: tempfile::TempDir,
}

impl DiskExecutionIndex {
    pub(super) fn new() -> Result<Self, String> {
        let directory = tempfile::Builder::new()
            .prefix("lo2cin4bt-execution-index-")
            .tempdir()
            .map_err(disk_error)?;
        let connection =
            Connection::open(directory.path().join("index.sqlite")).map_err(disk_error)?;
        connection.execute_batch("PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
            PRAGMA cache_size=-2048; PRAGMA temp_store=FILE; PRAGMA mmap_size=0;
            CREATE TABLE rows (symbol TEXT COLLATE BINARY NOT NULL, key BLOB NOT NULL,
                position INTEGER NOT NULL, PRIMARY KEY(symbol,key)) WITHOUT ROWID;
            CREATE TABLE timeline (key BLOB PRIMARY KEY, first_position INTEGER UNIQUE NOT NULL) WITHOUT ROWID;
            BEGIN;").map_err(disk_error)?;
        Ok(Self {
            connection,
            _directory: directory,
        })
    }

    fn insert(&self, symbol: &str, key: &[u8], position: usize) -> Result<(), String> {
        let position = i64::try_from(position).map_err(disk_error)?;
        let changed = self
            .connection
            .prepare_cached("INSERT OR IGNORE INTO rows VALUES (?1,?2,?3)")
            .map_err(disk_error)?
            .execute(rusqlite::params![symbol, key, position])
            .map_err(disk_error)?;
        if changed == 0 {
            return Err("v3 runtime execution has duplicate symbol/time rows".into());
        }
        self.connection
            .prepare_cached("INSERT OR IGNORE INTO timeline VALUES (?1,?2)")
            .map_err(disk_error)?
            .execute(rusqlite::params![key, position])
            .map_err(disk_error)?;
        Ok(())
    }

    pub(super) fn replace_position(
        &self,
        symbol: &str,
        key: &[u8],
        position: usize,
    ) -> Result<(), String> {
        let position = i64::try_from(position).map_err(disk_error)?;
        self.connection
            .prepare_cached(
                "INSERT INTO rows VALUES (?1,?2,?3)
            ON CONFLICT(symbol,key) DO UPDATE SET position=excluded.position",
            )
            .map_err(disk_error)?
            .execute(rusqlite::params![symbol, key, position])
            .map_err(disk_error)?;
        Ok(())
    }
    pub(super) fn get(&self, symbol: &str, key: &[u8]) -> Result<Option<usize>, String> {
        use rusqlite::OptionalExtension;
        let position: Option<i64> = self
            .connection
            .prepare_cached("SELECT position FROM rows WHERE symbol=?1 AND key=?2")
            .map_err(disk_error)?
            .query_row(rusqlite::params![symbol, key], |row| row.get(0))
            .optional()
            .map_err(disk_error)?;
        position
            .map(|value| usize::try_from(value).map_err(disk_error))
            .transpose()
    }

    #[cfg(test)]
    fn ordered_rows(&self, symbols: &[String], control: Option<RuntimeReplayControl<'_>>) -> Result<BTreeMap<String, RowHistory>, String> {
        self.ordered_rows_with_prehistory(symbols, control, None)
    }
    fn ordered_rows_with_prehistory(
        &self, symbols: &[String], control: Option<RuntimeReplayControl<'_>>,
        sparse_prehistory_before: Option<&str>,
    ) -> Result<BTreeMap<String, RowHistory>, String> {
        self.connection
            .execute_batch("COMMIT")
            .map_err(disk_error)?;
        let count: i64 = self
            .connection
            .query_row("SELECT count(*) FROM timeline", [], |row| row.get(0))
            .map_err(disk_error)?;
        let count = usize::try_from(count).map_err(disk_error)?;
        let mut output = BTreeMap::new();
        for symbol in symbols {
            let mut positions = RowHistory::filled(count, 0)?;
            // Walk first-seen order, performing an exact primary-key lookup.
            // CROSS JOIN pins the outer timeline scan and avoids a row-sized sort.
            let mut statement = self
                .connection
                .prepare_cached(
                    "SELECT r.position,t.key FROM timeline t LEFT JOIN rows r
                 ON r.key=t.key AND r.symbol=?1 ORDER BY t.first_position",
                )
                .map_err(disk_error)?;
            let mut rows = statement.query([symbol]).map_err(disk_error)?;
            let mut seen = 0;
            while let Some(row) = rows.next().map_err(disk_error)? {
                if seen % 4096 == 0 {
                    execution_index_checkpoint(control, seen)?;
                }
                if seen >= count {
                    return Err(
                        "v3 runtime execution symbols do not share one complete timeline".into(),
                    );
                }
                positions[seen] = match row.get::<_, Option<i64>>(0).map_err(disk_error)? {
                    Some(position) => usize::try_from(position).map_err(disk_error)?,
                    None => {
                        let key: Vec<u8> = row.get(1).map_err(disk_error)?;
                        if symbols.first() == Some(symbol) || sparse_prehistory_before.is_none_or(|start| key.as_slice() >= start.as_bytes()) {
                            return Err("v3 runtime execution symbols do not share one complete timeline".into());
                        }
                        usize::MAX
                    }
                };
                seen += 1;
            }
            if seen != count {
                return Err(
                    "v3 runtime execution symbols do not share one complete timeline".into(),
                );
            }
            output.insert(symbol.clone(), positions);
        }
        Ok(output)
    }
}

pub(super) fn disk_execution_order(
    source_symbols: &StringChunked,
    labels: &StringChunked,
    events: &Int64Chunked,
    symbols: &[String],
    session_keys: bool,
    control: Option<RuntimeReplayControl<'_>>,
    sparse_prehistory_before: Option<&str>,
) -> Result<BTreeMap<String, RowHistory>, String> {
    let declared = symbols.iter().map(String::as_str).collect::<HashSet<_>>();
    let index = DiskExecutionIndex::new()?;
    for (position, ((symbol, label), event)) in source_symbols
        .iter()
        .flatten()
        .zip(labels.iter().flatten())
        .zip(events.iter().flatten())
        .enumerate()
    {
        if position % 4096 == 0 {
            execution_index_checkpoint(control, position)?;
        }
        if !declared.contains(symbol) {
            return Err("v3 runtime execution row has an undeclared symbol".into());
        }
        let event_key = event.to_be_bytes();
        index.insert(
            symbol,
            if session_keys {
                label.as_bytes()
            } else {
                &event_key
            },
            position,
        )?;
    }
    execution_index_checkpoint(control, source_symbols.len())?;
    let output = index.ordered_rows_with_prehistory(symbols, control, sparse_prehistory_before)?;
    execution_index_checkpoint(control, source_symbols.len())?;
    Ok(output)
}

pub(super) fn execution_index_checkpoint(
    control: Option<RuntimeReplayControl<'_>>,
    rows: usize,
) -> Result<(), String> {
    if let Some(control) = control {
        if (control.canceled)() {
            return Err("runtime_source_preparation_canceled".into());
        }
        (control.phase_progress)("execution_index_rows", &rows.to_string());
        if (control.canceled)() {
            return Err("runtime_source_preparation_canceled".into());
        }
    }
    Ok(())
}

pub(super) fn execution_index_heap_budget() -> usize {
    #[cfg(test)]
    if let Ok(value) = std::env::var("LO2CIN4BT_TEST_EXECUTION_INDEX_BYTES") {
        return value
            .parse()
            .expect("execution index test budget must be a usize");
    }
    16 * 1024 * 1024
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn disk_execution_keeps_first_seen_order_and_rejects_incomplete_or_duplicate_rows() {
        let index = DiskExecutionIndex::new().unwrap();
        index.insert("B", b"later", 0).unwrap();
        index.insert("A", b"earlier", 1).unwrap();
        index.insert("A", b"later", 2).unwrap();
        index.insert("B", b"earlier", 3).unwrap();
        let path = index._directory.path().to_path_buf();
        let rows = index.ordered_rows(&["A".into(), "B".into()], None).unwrap();
        assert_eq!(rows["A"].as_slice(), &[2, 1]);
        assert_eq!(rows["B"].as_slice(), &[0, 3]);
        drop(index);
        assert!(!path.exists());
        assert_eq!(rows["A"].as_slice(), &[2, 1]);
        let index = DiskExecutionIndex::new().unwrap();
        index.insert("A", b"x", 0).unwrap();
        assert!(index
            .insert("A", b"x", 1)
            .unwrap_err()
            .contains("duplicate"));
        assert!(index
            .ordered_rows(&["A".into(), "B".into()], None)
            .err()
            .unwrap()
            .contains("complete timeline"));
    }
}
