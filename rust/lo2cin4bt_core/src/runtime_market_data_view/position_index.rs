//! Disk-backed exact source-ID lookup. Duplicate IDs are rejected by the same
//! caller as the small borrowed-key map; failures never masquerade as absence.
use rusqlite::{Connection, OptionalExtension};

pub(super) struct DiskSourcePositions {
    connection: Connection,
    _directory: tempfile::TempDir,
}

fn disk_error(error: impl std::fmt::Display) -> String {
    format!("reference position disk index failed: {error}")
}

impl DiskSourcePositions {
    pub(super) fn new() -> Result<Self, String> {
        let directory = tempfile::Builder::new()
            .prefix("lo2cin4bt-reference-positions-")
            .tempdir()
            .map_err(disk_error)?;
        let connection =
            Connection::open(directory.path().join("positions.sqlite")).map_err(disk_error)?;
        connection.execute_batch(
            "PRAGMA journal_mode=OFF; PRAGMA synchronous=OFF; PRAGMA temp_store=FILE;
             PRAGMA cache_size=-2048; PRAGMA mmap_size=0;
             CREATE TABLE positions (source_id TEXT COLLATE BINARY PRIMARY KEY,
                 source_index INTEGER NOT NULL, session TEXT COLLATE BINARY NOT NULL,
                 event_ns INTEGER NOT NULL, available_ns INTEGER NOT NULL) WITHOUT ROWID;
             CREATE INDEX session_cutoff ON positions(session, available_ns, event_ns, source_id DESC);
             CREATE INDEX asof_cutoff ON positions(available_ns, event_ns, source_id DESC); BEGIN;")
            .map_err(disk_error)?;
        Ok(Self {
            connection,
            _directory: directory,
        })
    }

    pub(super) fn insert(
        &self,
        id: &str,
        position: usize,
        session: &str,
        event: i64,
        available: i64,
    ) -> Result<bool, String> {
        let position = i64::try_from(position).map_err(disk_error)?;
        let changed = self
            .connection
            .prepare_cached("INSERT OR IGNORE INTO positions VALUES (?1, ?2, ?3, ?4, ?5)")
            .map_err(disk_error)?
            .execute(rusqlite::params![id, position, session, event, available])
            .map_err(disk_error)?;
        Ok(changed == 0)
    }

    pub(super) fn finish(&self) -> Result<(), String> {
        self.connection.execute_batch("COMMIT").map_err(disk_error)
    }

    pub(super) fn get(&self, id: &str) -> Result<Option<usize>, String> {
        let value: Option<i64> = self
            .connection
            .prepare_cached("SELECT source_index FROM positions WHERE source_id=?1")
            .map_err(disk_error)?
            .query_row([id], |row| row.get(0))
            .optional()
            .map_err(disk_error)?;
        value
            .map(|position| usize::try_from(position).map_err(disk_error))
            .transpose()
    }

    pub(super) fn session_count(&self) -> Result<usize, String> {
        let count: i64 = self
            .connection
            .query_row(
                "SELECT count(*) FROM (SELECT session FROM positions GROUP BY session)",
                [],
                |r| r.get(0),
            )
            .map_err(disk_error)?;
        usize::try_from(count).map_err(disk_error)
    }

    pub(super) fn select_session(
        &self,
        session: &str,
        cutoff: Option<i64>,
    ) -> Result<Option<(usize, bool)>, String> {
        if let Some(cutoff) = cutoff {
            let position: Option<i64> = self
                .connection
                .prepare_cached(
                    "SELECT source_index FROM positions WHERE session=?1 AND available_ns<=?2
                 ORDER BY available_ns DESC, event_ns DESC, source_id ASC LIMIT 1",
                )
                .map_err(disk_error)?
                .query_row(rusqlite::params![session, cutoff], |r| r.get(0))
                .optional()
                .map_err(disk_error)?;
            if let Some(position) = position {
                return Ok(Some((usize::try_from(position).map_err(disk_error)?, true)));
            }
        }
        let position: Option<i64> = self
            .connection
            .prepare_cached(
                "SELECT source_index FROM positions WHERE session=?1
             ORDER BY available_ns DESC, event_ns DESC, source_id ASC LIMIT 1",
            )
            .map_err(disk_error)?
            .query_row([session], |r| r.get(0))
            .optional()
            .map_err(disk_error)?;
        position
            .map(|p| usize::try_from(p).map(|p| (p, false)).map_err(disk_error))
            .transpose()
    }

    pub(super) fn select_asof(&self, cutoff: i64) -> Result<Option<usize>, String> {
        let position: Option<i64> = self
            .connection
            .prepare_cached(
                "SELECT source_index FROM positions WHERE available_ns<=?1
             ORDER BY available_ns DESC, event_ns DESC, source_id ASC LIMIT 1",
            )
            .map_err(disk_error)?
            .query_row([cutoff], |r| r.get(0))
            .optional()
            .map_err(disk_error)?;
        position
            .map(|p| usize::try_from(p).map_err(disk_error))
            .transpose()
    }

    #[cfg(test)]
    pub(super) fn path(&self) -> std::path::PathBuf {
        self._directory.path().join("positions.sqlite")
    }
}

pub(super) fn reference_position_heap_budget() -> usize {
    #[cfg(test)]
    if let Ok(value) = std::env::var("LO2CIN4BT_TEST_REFERENCE_POSITION_BYTES") {
        return value.parse().expect("test position budget must be a usize");
    }
    16 * 1024 * 1024
}
