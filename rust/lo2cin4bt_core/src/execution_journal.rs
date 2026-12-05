//! Durable operation transactions owned by the existing financial sink layer.
//! Separate versioned rows: perpetual operations are not cash financial events.
use super::SinkError;
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

const SCHEMA: &str = "execution_journal.v1";
const MAX_ROW: usize = 1024 * 1024;
// These are disk/workload bounds, not retained heap allowances. Individual
// records and the SQLite page cache remain bounded independently.
const MAX_TOTAL: u64 = 64 * 1024 * 1024 * 1024;
const MAX_ROWS: u64 = 100_000_000;
const MEMORY_TOTAL: u64 = 192 * 1024 * 1024;
const MEMORY_ROWS: u64 = 300_000;
const CACHE_PRAGMAS: &str = "PRAGMA cache_size=-2048; PRAGMA mmap_size=0; PRAGMA temp_store=FILE;";
const DURABLE_PRAGMAS: &str = "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA wal_autocheckpoint=256; PRAGMA journal_size_limit=4194304; PRAGMA cache_size=-2048; PRAGMA mmap_size=0; PRAGMA temp_store=FILE;";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JournalHead {
    pub count: u64,
    pub digest: String,
    pub payload_bytes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(windows)]
    #[test]
    fn durable_journal_creates_and_reopens_long_windows_paths() {
        let directory = tempfile::tempdir().unwrap();
        let mut root = directory.path().to_path_buf();
        while root.as_os_str().len() < 290 {
            root.push("long_managed_snapshot_component");
        }
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("operations.sqlite");
        let context = b"long_path_verification";
        let mut journal = ExecutionJournal::create(&path, context).unwrap();
        journal.append("first", b"command", b"record").unwrap();
        let head = journal.head();
        drop(journal);
        for read_only in [true, false] {
            let reopened = if read_only {
                ExecutionJournal::open_read_only(&path, context, &head)
            } else {
                ExecutionJournal::open(&path, context, &head)
            }
            .unwrap();
            assert_eq!(reopened.head(), head);
            assert_eq!(reopened.row(1).unwrap().record, b"record");
        }
        assert!(ExecutionJournal::create(&path, context).is_err());
    }

    #[test]
    fn memory_and_durable_journals_use_identical_digest_and_bounds() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("operations.sqlite");
        let context = b"{\"context\":\"verification\"}";
        let mut durable = ExecutionJournal::create(&path, context).unwrap();
        let mut memory = ExecutionJournal::create_in_memory(context).unwrap();
        assert_eq!(durable.head(), memory.head());
        for (key, command, record) in [
            ("a", b"one".as_slice(), b"first".as_slice()),
            ("b", b"two".as_slice(), b"second".as_slice()),
        ] {
            durable.append(key, command, record).unwrap();
            memory.append(key, command, record).unwrap();
            assert_eq!(durable.head(), memory.head());
            assert_eq!(memory.lookup(key, command).unwrap(), Some(record.to_vec()));
            assert!(memory.lookup(key, b"conflicting command").is_err());
        }
        for cursor in 1..=memory.head().count {
            let a = durable.row(cursor).unwrap();
            let b = memory.row(cursor).unwrap();
            assert_eq!(
                (a.key, a.command, a.record, a.digest),
                (b.key, b.command, b.record, b.digest)
            );
        }
        let head = memory.head();
        assert!(memory
            .append("oversized", &vec![0; MAX_ROW + 1], b"record")
            .is_err());
        assert_eq!(memory.head(), head);
        assert!(ExecutionJournal::create_in_memory(b"").is_err());
        assert!(ExecutionJournal::create_in_memory(&vec![0; 16385]).is_err());
        assert!(
            ExecutionJournal::create(&path, context).is_err(),
            "durable results cannot be replaced"
        );
    }
}
pub(crate) struct JournalRow {
    pub key: String,
    pub command: Vec<u8>,
    pub record: Vec<u8>,
    pub digest: String,
}
pub(crate) struct ExecutionJournal {
    conn: Connection,
    head: JournalHead,
    max_total: u64,
    max_rows: u64,
    checkpoint_for_export: bool,
    has_posting_table: bool,
    // Connection must close before the temporary file lease on Windows.
    _temporary: Option<tempfile::NamedTempFile>,
}
fn error(code: &'static str) -> SinkError {
    SinkError::Stage {
        stage: "execution_journal",
        code,
        event_id: "<journal>".into(),
    }
}
fn hash(parts: &[&[u8]]) -> String {
    let mut h = Sha256::new();
    h.update(SCHEMA.as_bytes());
    for part in parts {
        h.update((part.len() as u64).to_be_bytes());
        h.update(part);
    }
    format!("{:x}", h.finalize())
}
fn head_from_db(conn: &Connection) -> Result<JournalHead, SinkError> {
    let (count, digest, bytes): (i64, String, i64) = conn
        .query_row(
            "SELECT count,digest,payload_bytes FROM execution_journal_meta WHERE singleton=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .map_err(|_| error("metadata"))?;
    if count < 0
        || count as u64 > MAX_ROWS
        || bytes < 0
        || bytes as u64 > MAX_TOTAL
        || digest.len() != 64
        || !digest.bytes().all(|c| c.is_ascii_hexdigit())
    {
        return Err(error("metadata_bounds"));
    }
    Ok(JournalHead {
        count: count as u64,
        digest,
        payload_bytes: bytes as u64,
    })
}
impl ExecutionJournal {
    pub(crate) fn create(path: &Path, context: &[u8]) -> Result<Self, SinkError> {
        if context.is_empty() || context.len() > 16384 {
            return Err(error("context_bounds"));
        }
        // Never truncate or repurpose another result or an existing ledger.
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(path)
            .map_err(|_| error("create_new"))?;
        // SQLite needs Windows' extended namespace for managed snapshot paths.
        // Keep ordinary names in metadata; canonicalize only the existing I/O file.
        let sqlite_path = path.canonicalize().map_err(|_| error("open_path"))?;
        let conn = Connection::open_with_flags(sqlite_path, OpenFlags::SQLITE_OPEN_READ_WRITE)
            .map_err(|_| error("open"))?;
        conn.execute_batch(DURABLE_PRAGMAS)
            .map_err(|_| error("durability"))?;
        let mut journal = Self::initialize(conn, context)?;
        journal.checkpoint_for_export = true;
        Ok(journal)
    }
    #[cfg(test)]
    pub(crate) fn create_in_memory(context: &[u8]) -> Result<Self, SinkError> {
        let mut journal = Self::create_scan(context)?;
        journal.max_total = 32 * 1024 * 1024;
        journal.max_rows = 100_000;
        Ok(journal)
    }

    pub(crate) fn create_scan(context: &[u8]) -> Result<Self, SinkError> {
        if context.is_empty() || context.len() > 16384 {
            return Err(error("context_bounds"));
        }
        let conn = Connection::open_in_memory().map_err(|_| error("open_memory"))?;
        conn.execute_batch("PRAGMA cache_size=-2048; PRAGMA temp_store=MEMORY;")
            .map_err(|_| error("cache_bounds"))?;
        let mut journal = Self::initialize(conn, context)?;
        journal.max_total = MEMORY_TOTAL;
        journal.max_rows = MEMORY_ROWS;
        Ok(journal)
    }
    /// Repeatable verification history lives on disk. It never publishes a
    /// durable result, and keeps exactly the same transaction/digest semantics.
    pub(crate) fn create_temporary(context: &[u8]) -> Result<Self, SinkError> {
        if context.is_empty() || context.len() > 16384 { return Err(error("context_bounds")); }
        let file = tempfile::NamedTempFile::new().map_err(|_| error("temporary_file"))?;
        let path = file.path().canonicalize().map_err(|_| error("open_path"))?;
        let conn = Connection::open(path).map_err(|_| error("open_temporary"))?;
        // A failed verification is discarded; this is never the acknowledged
        // result journal. WAL transactions still protect operation atomicity,
        // and checkpointing bounds the pending disk log independently of heap.
        conn.execute_batch(DURABLE_PRAGMAS).map_err(|_| error("cache_bounds"))?;
        conn.execute_batch("PRAGMA synchronous=OFF;")
            .map_err(|_| error("temporary_mode"))?;
        let mut journal = Self::initialize(conn, context)?;
        journal._temporary = Some(file);
        Ok(journal)
    }
    fn initialize(mut conn: Connection, context: &[u8]) -> Result<Self, SinkError> {
        let tx = conn.transaction().map_err(|_| error("transaction"))?;
        tx.execute_batch("CREATE TABLE execution_journal_meta(singleton INTEGER PRIMARY KEY CHECK(singleton=1),schema TEXT NOT NULL,context BLOB NOT NULL,count INTEGER NOT NULL,digest TEXT NOT NULL,payload_bytes INTEGER NOT NULL); CREATE TABLE execution_journal_rows(cursor INTEGER PRIMARY KEY,operation_key TEXT UNIQUE NOT NULL,command BLOB NOT NULL,record BLOB NOT NULL,digest TEXT NOT NULL);").map_err(|_|error("schema"))?;
        let head = JournalHead {
            count: 0,
            digest: hash(&[context]),
            payload_bytes: 0,
        };
        tx.execute(
            "INSERT INTO execution_journal_meta VALUES(1,?1,?2,0,?3,0)",
            params![SCHEMA, context, head.digest],
        )
        .map_err(|_| error("context"))?;
        tx.commit().map_err(|_| error("commit"))?;
        Ok(Self { conn, head, max_total: MAX_TOTAL, max_rows: MAX_ROWS, checkpoint_for_export: false, has_posting_table: false, _temporary: None })
    }
    pub(crate) fn open(
        path: &Path,
        context: &[u8],
        expected: &JournalHead,
    ) -> Result<Self, SinkError> {
        Self::open_existing(path, context, expected, false)
    }
    pub(crate) fn open_read_only(
        path: &Path,
        context: &[u8],
        expected: &JournalHead,
    ) -> Result<Self, SinkError> {
        Self::open_existing(path, context, expected, true)
    }
    fn open_existing(
        path: &Path,
        context: &[u8],
        expected: &JournalHead,
        read_only: bool,
    ) -> Result<Self, SinkError> {
        let flags = if read_only {
            OpenFlags::SQLITE_OPEN_READ_ONLY
        } else {
            OpenFlags::SQLITE_OPEN_READ_WRITE
        };
        let sqlite_path = path
            .canonicalize()
            .map_err(|_| error("open_existing_path"))?;
        let conn =
            Connection::open_with_flags(sqlite_path, flags).map_err(|_| error("open_existing"))?;
        conn.execute_batch(CACHE_PRAGMAS).map_err(|_| error("cache_bounds"))?;
        let (schema,stored):(String,Vec<u8>)=conn.query_row("SELECT schema,context FROM execution_journal_meta WHERE singleton=1 AND length(context)<=16384",[],|r|Ok((r.get(0)?,r.get(1)?))).map_err(|_|error("context"))?;
        if schema != SCHEMA || stored != context {
            return Err(error("context_mismatch"));
        }
        let head = head_from_db(&conn)?;
        if &head != expected {
            return Err(error("trusted_head_mismatch"));
        }
        let actual: i64 = conn
            .query_row("SELECT COUNT(*) FROM execution_journal_rows", [], |r| {
                r.get(0)
            })
            .map_err(|_| error("count"))?;
        if actual != head.count as i64 {
            return Err(error("row_count"));
        }
        let has_posting_table = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name='unified_posting_batches' AND type='table')",
            [], |row| row.get::<_, bool>(0),
        ).map_err(|_| error("posting_schema"))?;
        if has_posting_table && conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM unified_posting_batches p LEFT JOIN execution_journal_rows j USING(operation_key) WHERE j.cursor IS NULL)",
            [], |row| row.get::<_, bool>(0),
        ).map_err(|_| error("posting_schema"))? {
            return Err(error("posting_orphan"));
        }
        let journal = Self { conn, head, max_total: MAX_TOTAL, max_rows: MAX_ROWS,
            checkpoint_for_export: !read_only, has_posting_table, _temporary: None };
        let mut digest = hash(&[context]);
        let mut bytes = 0u64;
        for cursor in 1..=journal.head.count {
            let row = journal.row(cursor)?;
            bytes = bytes
                .checked_add((row.command.len() + row.record.len()) as u64)
                .ok_or(error("byte_overflow"))?;
            if bytes > MAX_TOTAL {
                return Err(error("byte_limit"));
            }
            digest = hash(&[
                digest.as_bytes(),
                &cursor.to_be_bytes(),
                row.key.as_bytes(),
                &row.command,
                &row.record,
            ]);
            if digest != row.digest {
                return Err(error("row_digest"));
            }
        }
        if digest != journal.head.digest || bytes != journal.head.payload_bytes {
            return Err(error("head_digest"));
        }
        if !read_only {
            journal.conn.execute_batch(DURABLE_PRAGMAS)
                .map_err(|_| error("durability"))?;
        }
        Ok(journal)
    }
    /// Export is allowed only after every WAL page reaches the main file.
    /// A reader blocking checkpointing is an explicit failure, never a receipt
    /// for a main file that omits acknowledged operations.
    pub(crate) fn begin_private_run(&self) -> Result<(), SinkError> {
        self.conn.execute_batch("BEGIN IMMEDIATE").map_err(|_| error("run_begin"))
    }

    pub(crate) fn checkpoint_export(&self) -> Result<(), SinkError> {
        if !self.conn.is_autocommit() {
            self.conn.execute_batch("COMMIT").map_err(|_| error("run_commit"))?;
        }
        if self.checkpoint_for_export {
            let (busy, log, written): (i64, i64, i64) = self.conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                .map_err(|_| error("export_checkpoint"))?;
            if busy != 0 || log != written { return Err(error("export_checkpoint_busy")); }
        }
        Ok(())
    }
    pub(crate) fn head(&self) -> JournalHead {
        self.head.clone()
    }
    pub(crate) fn row(&self, cursor: u64) -> Result<JournalRow, SinkError> {
        self.conn.prepare_cached("SELECT operation_key,command,record,digest FROM execution_journal_rows WHERE cursor=?1 AND length(operation_key)<=1024 AND length(command)<=?2 AND length(record)<=?2 AND length(digest)=64")
            .map_err(|_|error("row_query"))?.query_row(params![cursor as i64,MAX_ROW as i64],|r|Ok(JournalRow{key:r.get(0)?,command:r.get(1)?,record:r.get(2)?,digest:r.get(3)?})).map_err(|_|error("row_missing_or_oversized"))
    }
    pub(crate) fn postings(&self, key: &str) -> Result<Option<Vec<u8>>, SinkError> {
        if !self.has_posting_table {
            return Ok(None);
        }
        // An oversized value must fail validation rather than resemble a missing batch.
        self.conn.prepare_cached(
            "SELECT CASE WHEN length(payload)<=?2 THEN payload ELSE NULL END FROM unified_posting_batches WHERE operation_key=?1",
        ).map_err(|_| error("posting_query"))?
            .query_row(params![key, MAX_ROW as i64], |row| row.get(0))
            .optional().map_err(|_| error("posting_read"))
    }
    pub(crate) fn verify_member_ownership(&self) -> Result<(), SinkError> {
        if self.has_member_table()? && self.conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM journal_wallet_members m LEFT JOIN execution_journal_rows j USING(operation_key) WHERE j.cursor IS NULL)",
            [], |row| row.get::<_,bool>(0),
        ).map_err(|_| error("member_ownership"))? {
            return Err(error("orphan_wallet_member"));
        }
        Ok(())
    }

    fn has_member_table(&self) -> Result<bool, SinkError> {
        self.conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='journal_wallet_members')",
            [], |row|row.get(0)).map_err(|_|error("member_schema"))
    }

    pub(crate) fn group_members(&self, key: &str) -> Result<Vec<Vec<u8>>, SinkError> {
        if !self.has_member_table()? { return Ok(vec![]); }
        let mut stmt=self.conn.prepare_cached(
            "SELECT member_index, CASE WHEN length(payload)<=?2 THEN payload ELSE NULL END
             FROM journal_wallet_members WHERE operation_key=?1 ORDER BY member_index LIMIT 129",
        ).map_err(|_|error("member_query"))?;
        let mut rows=stmt.query(params![key,MAX_ROW as i64]).map_err(|_|error("member_query"))?;
        let mut members=Vec::new();
        let mut remaining=MAX_ROW;
        while let Some(row)=rows.next().map_err(|_|error("member_read"))? {
            let index: i64=row.get(0).map_err(|_|error("member_index"))?;
            let payload: Vec<u8>=row.get(1).map_err(|_|error("member_payload"))?;
            if index!=members.len() as i64 || members.len()>=128 {return Err(error("member_index"));}
            remaining=remaining.checked_sub(payload.len()).ok_or(error("member_capacity"))?;
            members.push(payload);
        }
        Ok(members)
    }

    pub(crate) fn lookup(&self, key: &str, command: &[u8]) -> Result<Option<Vec<u8>>, SinkError> {
        if key.is_empty() || key.len() > 1024 || command.len() > MAX_ROW {
            return Err(error("command_bounds"));
        }
        let cursor: Option<i64> = self
            .conn
            .query_row(
                "SELECT cursor FROM execution_journal_rows WHERE operation_key=?1",
                [key],
                |r| r.get(0),
            )
            .optional()
            .map_err(|_| error("lookup"))?;
        if let Some(cursor) = cursor {
            if cursor <= 0 || cursor as u64 > self.head.count {
                return Err(error("stale_writer"));
            }
            let row = self.row(cursor as u64)?;
            if row.command != command {
                return Err(error("operation_conflict"));
            }
            return Ok(Some(row.record));
        }
        Ok(None)
    }
    #[cfg(test)]
    pub(crate) fn append(
        &mut self,
        key: &str,
        command: &[u8],
        record: &[u8],
    ) -> Result<(), SinkError> {
        self.append_with_postings(key, command, record, None)
    }

    pub(crate) fn append_with_postings(
        &mut self, key: &str, command: &[u8], record: &[u8], postings: Option<&[u8]>,
    ) -> Result<(), SinkError> {
        self.append_group(key, command, record, postings, &[])
    }

    pub(crate) fn append_group(
        &mut self, key: &str, command: &[u8], record: &[u8], postings: Option<&[u8]>,
        members: &[Vec<u8>],
    ) -> Result<(), SinkError> {
        members.iter().try_fold(0_usize, |sum,value| sum.checked_add(value.len()))
            .filter(|n| *n <= MAX_ROW).ok_or(error("member_capacity"))?;
        let total = self
            .head
            .payload_bytes
            .checked_add((command.len() + record.len()) as u64)
            .ok_or(error("byte_overflow"))?;
        if key.is_empty() || key.len() > 1024 || command.len() > MAX_ROW
            || record.len() > MAX_ROW || postings.is_some_and(|value| value.len() > MAX_ROW)
            || total > self.max_total
            || members.len() > 128
            || self.head.count >= self.max_rows
        {
            return Err(error("capacity"));
        }
        let cursor = self.head.count + 1;
        let digest = hash(&[
            self.head.digest.as_bytes(),
            &cursor.to_be_bytes(),
            key.as_bytes(),
            command,
            record,
        ]);
        let append = |tx: &Connection| -> Result<(), SinkError> {
            if head_from_db(tx)? != self.head {
                return Err(error("stale_writer"));
            }
            tx.execute(
                "INSERT INTO execution_journal_rows VALUES(?1,?2,?3,?4,?5)",
                params![cursor as i64, key, command, record, digest],
            )
            .map_err(|_| error("append"))?;
            tx.execute("UPDATE execution_journal_meta SET count=?1,digest=?2,payload_bytes=?3 WHERE singleton=1",params![cursor as i64,digest,total as i64]).map_err(|_|error("head_update"))?;
            if let Some(postings) = postings {
                tx.execute_batch("CREATE TABLE IF NOT EXISTS unified_posting_batches (operation_key TEXT PRIMARY KEY, payload BLOB NOT NULL)")
                    .map_err(|_| error("posting_schema"))?;
                tx.execute("INSERT INTO unified_posting_batches VALUES (?1, ?2)", params![key, postings])
                    .map_err(|_| error("posting_append"))?;
            }
            if !members.is_empty() {
                tx.execute_batch("CREATE TABLE IF NOT EXISTS journal_wallet_members (
                    operation_key TEXT NOT NULL, member_index INTEGER NOT NULL, payload BLOB NOT NULL,
                    PRIMARY KEY(operation_key, member_index))").map_err(|_| error("member_schema"))?;
                for (index, payload) in members.iter().enumerate() {
                    tx.execute("INSERT INTO journal_wallet_members VALUES (?1,?2,?3)",
                        params![key,index as i64,payload]).map_err(|_|error("member_append"))?;
                }
            }
            Ok(())
        };
        if self.conn.is_autocommit() {
            let tx = self.conn.transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|_| error("transaction"))?;
            append(&tx)?;
            tx.commit().map_err(|_| error("commit"))?;
        } else {
            let tx = self.conn.savepoint().map_err(|_| error("savepoint"))?;
            append(&tx)?;
            tx.commit().map_err(|_| error("commit"))?;
        }
        self.has_posting_table |= postings.is_some();
        self.head = JournalHead {
            count: cursor,
            digest,
            payload_bytes: total,
        };
        Ok(())
    }
}

#[cfg(test)]
mod resource_and_durability_tests {
    use super::*;

    #[test]
    fn s3p2_private_run_commits_once_and_scan_has_no_database_path() {
        let context = b"one exact private account";
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("period.sqlite");
        let mut committed = ExecutionJournal::create(&path, context).unwrap();
        let empty = committed.head();
        committed.begin_private_run().unwrap();
        committed.append_group("one", b"command", b"result", None, &[b"first".to_vec(), b"second".to_vec()]).unwrap();
        // Another connection can see the durable schema, but cannot see the
        // uncommitted operation or either posting leg.
        assert!(ExecutionJournal::open_read_only(&path, context, &empty).unwrap().group_members("one").unwrap().is_empty());
        let final_head = committed.head();
        committed.checkpoint_export().unwrap();
        assert_eq!(ExecutionJournal::open_read_only(&path, context, &final_head).unwrap().group_members("one").unwrap().len(), 2);

        let mut scan = ExecutionJournal::create_scan(context).unwrap();
        let file = scan.conn.query_row("PRAGMA database_list", [], |row| row.get::<_, String>(2)).unwrap();
        assert!(file.is_empty());
        scan.append_group("one", b"command", b"result", None, &[b"first".to_vec(), b"second".to_vec()]).unwrap();
        assert_eq!(scan.head(), final_head);
    }

    #[test]
    fn s2_property_sqlite_group_rollback() {
        crate::invariant_property_tests::cases("sqlite_atomic", |case, rng| {
            let context = case.to_le_bytes();
            let mut journal = ExecutionJournal::create_in_memory(&context).unwrap();
            if case % 2 == 0 {
                journal.begin_private_run().unwrap();
            }
            let member = rng.below(u64::MAX).to_le_bytes().to_vec();
            journal.append_group("seed", b"cmd", b"record", None, std::slice::from_ref(&member)).unwrap();
            journal.conn.execute_batch("CREATE TRIGGER reject_second_leg BEFORE INSERT ON journal_wallet_members WHEN NEW.member_index=1 AND NEW.payload=X'00' BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
            let before = journal.head();
            assert!(journal.append_group("trade", &context, b"result", Some(b"posting"), &[member.clone(), vec![0]]).is_err());
            assert_eq!(journal.head(), before);
            assert!(journal.lookup("trade", &context).unwrap().is_none());
            assert!(journal.group_members("trade").unwrap().is_empty());
            assert!(journal.postings("trade").unwrap().is_none());
            let two = [member, vec![1]];
            journal.append_group("trade", &context, b"result", Some(b"posting"), &two).unwrap();
            assert_eq!(journal.lookup("trade", &context).unwrap().as_deref(), Some(b"result".as_slice()));
            let committed = journal.head();
            assert!(journal.append_group("trade", &context, b"result", Some(b"posting"), &two).is_err());
            assert_eq!(journal.head(), committed);
            assert_eq!(journal.group_members("trade").unwrap(), two);
        });
    }

    #[test]
    fn temporary_verification_exceeds_old_total_without_a_heap_database() {
        let context = b"large-source-verification";
        let mut journal = ExecutionJournal::create_temporary(context).unwrap();
        let path = journal._temporary.as_ref().unwrap().path().to_owned();
        let cache: i64 = journal.conn.query_row("PRAGMA cache_size", [], |r| r.get(0)).unwrap();
        assert_eq!(cache, -2048);
        let payload = vec![b'x'; 512 * 1024];
        for i in 0..65 { journal.append(&format!("row-{i}"), b"command", &payload).unwrap(); }
        let head = journal.head();
        assert!(head.payload_bytes > 32 * 1024 * 1024);
        let reopened = ExecutionJournal::open_read_only(&path, context, &head).unwrap();
        assert_eq!(reopened.row(65).unwrap().record, payload);
        drop(reopened);
        drop(journal);
        assert!(!path.exists(), "temporary history was not cleaned up");
    }

    #[test]
    fn export_checkpoint_makes_the_main_file_self_contained_before_close() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("journal.sqlite");
        let mut journal = ExecutionJournal::create(&path, b"export").unwrap();
        journal.append("op", b"command", b"result").unwrap();
        journal.checkpoint_export().unwrap();
        // Copy only the main file while the writer is still open.
        let copied = dir.path().join("standalone.sqlite");
        std::fs::copy(&path, &copied).unwrap();
        let recovered = ExecutionJournal::open_read_only(&copied, b"export", &journal.head()).unwrap();
        assert_eq!(recovered.row(1).unwrap().record, b"result");
    }

    #[test]
    fn export_refuses_a_reader_that_blocks_wal_checkpointing() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("busy.sqlite");
        let mut journal = ExecutionJournal::create(&path, b"busy").unwrap();
        journal.conn.busy_timeout(std::time::Duration::from_millis(5)).unwrap();
        journal.append("one", b"command", b"first").unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN;").unwrap();
        let _: i64 = reader.query_row("SELECT count FROM execution_journal_meta", [], |r|r.get(0)).unwrap();
        journal.append("two", b"command", b"second").unwrap();
        assert!(journal.checkpoint_export().is_err());
        reader.execute_batch("ROLLBACK;").unwrap();
        journal.checkpoint_export().unwrap();
        assert_eq!(journal.head().count, 2);
    }

    #[test]
    fn temporary_memory_and_durable_histories_keep_identical_heads() {
        let dir = tempfile::tempdir().unwrap();
        let context = b"three-storage-modes";
        let mut durable = ExecutionJournal::create(&dir.path().join("durable.sqlite"), context).unwrap();
        let mut memory = ExecutionJournal::create_in_memory(context).unwrap();
        let mut temporary = ExecutionJournal::create_temporary(context).unwrap();
        for i in 0..100 {
            let key = format!("operation-{i}");
            for journal in [&mut durable, &mut memory, &mut temporary] {
                journal.append(&key, b"exact-command", b"exact-record").unwrap();
                assert_eq!(journal.lookup(&key, b"exact-command").unwrap(), Some(b"exact-record".to_vec()));
            }
            assert_eq!(durable.head(), memory.head());
            assert_eq!(durable.head(), temporary.head());
        }
    }

    #[test]
    fn invalid_append_identity_does_not_change_acknowledged_head() {
        let mut journal = ExecutionJournal::create_temporary(b"identity").unwrap();
        let head = journal.head();
        for key in ["".to_owned(), "x".repeat(1025)] {
            assert!(journal.append(&key, b"command", b"result").is_err());
            assert_eq!(journal.head(), head);
        }
    }

    #[test]
    fn durable_journal_has_bounded_cache_and_full_sync_wal() {
        let dir = tempfile::tempdir().unwrap();
        let journal = ExecutionJournal::create(&dir.path().join("wal.sqlite"), b"bounded").unwrap();
        let mode: String = journal.conn.query_row("PRAGMA journal_mode", [], |r| r.get(0)).unwrap();
        let sync: i64 = journal.conn.query_row("PRAGMA synchronous", [], |r| r.get(0)).unwrap();
        let cache: i64 = journal.conn.query_row("PRAGMA cache_size", [], |r| r.get(0)).unwrap();
        assert_eq!(mode, "wal", "each committed operation must use the WAL rather than a rollback-journal rewrite");
        assert_eq!(sync, 2, "every acknowledged operation must remain durable");
        assert_eq!(cache, -2048);
    }

    // Diagnostic only: matched, nonfinancial storage workload. Not a backtest benchmark.
    #[test]
    #[ignore = "explicit matched journal I/O benchmark"]
    fn matched_journal_write_benchmark() {
        let dir = tempfile::tempdir().unwrap();
        let context = b"matched-journal-write";
        let mut reference = None;
        for repetition in 0..3 {
            for mode in ["delete", "wal"] {
                let path = dir.path().join(format!("{mode}-{repetition}.sqlite"));
                let mut journal = ExecutionJournal::create(&path, context).unwrap();
                journal.conn.execute_batch(&format!("PRAGMA journal_mode={mode}; PRAGMA synchronous=FULL; PRAGMA cache_size=-2048; PRAGMA mmap_size=0;")).unwrap();
                let started = std::time::Instant::now();
                for i in 0..1024 {
                    journal.append(&format!("operation-{i}"), &[b'c'; 128], &[b'r'; 1024]).unwrap();
                }
                let elapsed = started.elapsed().as_secs_f64();
                let head = journal.head();
                if let Some(ref reference) = reference { assert_eq!(&head, reference); }
                else { reference = Some(head.clone()); }
                drop(journal);
                let reopened = ExecutionJournal::open_read_only(&path, context, &head).unwrap();
                assert_eq!(reopened.head(), head);
                println!("JOURNAL_BENCH {}", serde_json::json!({"mode":mode,"repetition":repetition,"rows":1024,"command_bytes":128,"record_bytes":1024,"seconds":elapsed,"full_sync":true,"logical_head":head}));
            }
        }
    }
}
