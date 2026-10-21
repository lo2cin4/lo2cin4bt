//! Budgeted lookup of the last reference available at a cutoff. Large indexes
//! live in scratch SQLite; source columns remain the authoritative evidence.
use super::*;
use rusqlite::{Connection, OptionalExtension};

pub(super) const ASOF_INDEX_HEAP_BUDGET: usize = 16 * 1024 * 1024;

pub(super) enum BoundedAsOfIndex<'data> {
    Memory(Vec<IndexedReferenceEvidence<'data>>),
    Disk(DiskAsOfIndex),
}

pub(super) struct DiskAsOfIndex {
    // Close the database before removing its directory, including on Windows.
    connection: Connection,
    _directory: tempfile::TempDir,
}

fn index_error(error: impl std::fmt::Display) -> String {
    format!("runtime as-of disk index failed: {error}")
}

impl<'data> BoundedAsOfIndex<'data> {
    pub(super) fn build(rows: &ReferenceRowIndex<'data>, budget: usize) -> Result<Self, String> {
        if rows.source_ids.len().checked_mul(std::mem::size_of::<IndexedReferenceEvidence>())
            .is_some_and(|bytes| bytes <= budget) {
            return Ok(Self::Memory(build_asof_reference_index(rows)));
        }
        let directory = tempfile::Builder::new().prefix("lo2cin4bt-asof-index-")
            .tempdir().map_err(index_error)?;
        let mut connection = Connection::open(directory.path().join("index.sqlite"))
            .map_err(index_error)?;
        // This is disposable scratch, never a formal result or sealed source.
        // Disable durability work but keep page cache and sort scratch bounded.
        connection.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF;
             PRAGMA temp_store=FILE; PRAGMA mmap_size=0; PRAGMA cache_size=-2048;
             CREATE TABLE refs (source_index INTEGER NOT NULL,
               source_id TEXT COLLATE BINARY NOT NULL, event_ns INTEGER NOT NULL,
               available_ns INTEGER NOT NULL);") .map_err(index_error)?;
        {
            let transaction = connection.transaction().map_err(index_error)?;
            {
                let mut insert = transaction.prepare(
                    "INSERT INTO refs VALUES (?1, ?2, ?3, ?4)").map_err(index_error)?;
                for (index, ((id, event), available)) in rows.source_ids.iter().flatten()
                    .zip(rows.events.iter().flatten()).zip(rows.available.iter().flatten()).enumerate() {
                    let position = i64::try_from(index).map_err(index_error)?;
                    insert.execute(rusqlite::params![position, id, event, available])
                        .map_err(index_error)?;
                }
            }
            transaction.commit().map_err(index_error)?;
        }
        connection.execute_batch("CREATE INDEX cutoff_order ON refs
            (available_ns ASC, event_ns ASC, source_id DESC);") .map_err(index_error)?;
        Ok(Self::Disk(DiskAsOfIndex { connection, _directory: directory }))
    }

    pub(super) fn select(&self, rows: &ReferenceRowIndex<'data>, cutoff: i64)
        -> Result<Option<IndexedReferenceEvidence<'data>>, String> {
        match self {
            Self::Memory(index) => Ok(select_asof_reference_evidence(index, cutoff).cloned()),
            Self::Disk(index) => {
                let position: Option<i64> = index.connection.query_row(
                    "SELECT source_index FROM refs WHERE available_ns <= ?1
                     ORDER BY available_ns DESC, event_ns DESC, source_id ASC LIMIT 1",
                    [cutoff], |row| row.get(0)).optional().map_err(index_error)?;
                position.map(|position| {
                    let source_index = usize::try_from(position).map_err(index_error)?;
                    let evidence = rows.evidence(source_index)
                        .ok_or("runtime as-of disk index source position is invalid")?;
                    let source_id = rows.source_ids.get(source_index)
                        .ok_or("runtime as-of disk index source ID is missing")?;
                    Ok(IndexedReferenceEvidence { source_id, source_index,
                        event_ns: evidence.event_ns, available_ns: evidence.available_ns })
                }).transpose()
            }
        }
    }

    #[cfg(test)]
    pub(super) fn disk_path(&self) -> Option<std::path::PathBuf> {
        match self {
            Self::Disk(index) => Some(index._directory.path().join("index.sqlite")),
            _ => None,
        }
    }

    #[cfg(test)]
    pub(super) fn disk_cache_settings(&self) -> Option<(i64, i64, i64)> {
        match self {
            Self::Disk(index) => Some((
                index.connection.query_row("PRAGMA cache_size", [], |r| r.get(0)).unwrap(),
                index.connection.query_row("PRAGMA temp_store", [], |r| r.get(0)).unwrap(),
                index.connection.query_row("PRAGMA mmap_size", [], |r| r.get(0)).unwrap())),
            _ => None,
        }
    }
}

pub(super) fn asof_index_heap_budget() -> usize {
    #[cfg(test)]
    if let Ok(value) = std::env::var("LO2CIN4BT_TEST_ASOF_INDEX_BYTES") {
        return value.parse().expect("test as-of index budget must be a usize");
    }
    ASOF_INDEX_HEAP_BUDGET
}
