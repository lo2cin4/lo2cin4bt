//! Bounded F6 financial event sink and persistent event-ID lookup.
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fmt;
use std::path::Path;

pub const CANONICAL_SCHEMA: &str = "cash_financial_event.v1";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalContext {
    pub model_key: String,
    pub source_key: String,
    pub currency_key: String,
    pub cost_policy_key: String,
    pub reservation_policy_key: String,
    pub account_state_key: String,
    pub scales_key: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulatedDividendSettlementV1 {
    pub schema_version: String,
    pub delay_calendar_days: u32,
    pub due_calendar_date: String,
    pub effective_session_label: String,
    pub effective_time_ns: i64,
    pub settlement_source: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulatedSplitCashInLieuV1 {
    pub policy: String,
    pub price_atoms: i64,
    pub price_scale: u32,
    pub source_row_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CorporateActionPayloadV1 {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulation_resolution: Option<SimulatedSplitCashInLieuV1>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub corporate_action_knowledge: Option<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub settlement_policy: Option<serde_json::Value>,
    pub source_action_id: String,
    pub source_row_id: String,
    pub kind: String,
    pub per_share_money_atoms: Option<String>,
    pub split_numerator: i64,
    pub split_denominator: i64,
    #[serde(default)]
    pub eligible_quantity_atoms: String,
    #[serde(default)]
    pub per_share_money_scale: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_action_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub simulated_settlement: Option<SimulatedDividendSettlementV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settlement_money_atoms: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CashFinancialEventV1 {
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub stock_borrow: Option<StockBorrowPayloadV1>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash_budget_limit_atoms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_metadata: Option<CashOrderMetadata>,
    pub schema: String,
    pub scope_key: String,
    pub domain_key: String,
    pub event_id: String,
    pub effective_time_decimal: String,
    pub sequence_decimal: String,
    pub event_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<String>,
    pub side: String,
    pub quantity_decimal: String,
    pub price_decimal: String,
    pub fee_decimal: String,
    pub fill_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub corporate_action: Option<CorporateActionPayloadV1>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RetentionMode {
    Summary,
    Full,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SinkSnapshot {
    pub count: u64,
    pub ordered_digest: String,
    pub detail_rows: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FullEventRow {
    pub cursor: u64,
    pub event_id: String,
    pub sequence_decimal: String,
    pub canonical_payload: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SinkOutcome {
    Applied,
    DuplicateNoop,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SinkError {
    Stage {
        stage: &'static str,
        code: &'static str,
        event_id: String,
    },
}
impl fmt::Display for SinkError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Stage {
                stage,
                code,
                event_id,
            } => write!(f, "sink {stage}/{code} event={event_id}"),
        }
    }
}
impl std::error::Error for SinkError {}

#[derive(Clone)]
pub(crate) struct CanonicalEventDigest {
    hasher: Sha256,
}

impl CanonicalEventDigest {
    pub(crate) fn new(context: &CanonicalContext) -> Result<Self, SinkError> {
        let bytes = serde_jcs::to_vec(context).map_err(|_| SinkError::Stage {
            stage: "context",
            code: "jcs",
            event_id: "<context>".into(),
        })?;
        let mut hasher = Sha256::new();
        hasher.update(CANONICAL_SCHEMA.as_bytes());
        hasher.update((bytes.len() as u64).to_be_bytes());
        hasher.update(bytes);
        Ok(Self { hasher })
    }

    pub(crate) fn append_event(&mut self, bytes: &[u8], event_id: &str) -> Result<(), SinkError> {
        let length = u64::try_from(bytes.len()).map_err(|_| SinkError::Stage {
            stage: "digest",
            code: "length_overflow",
            event_id: event_id.to_string(),
        })?;
        self.hasher.update(CANONICAL_SCHEMA.as_bytes());
        self.hasher.update(length.to_be_bytes());
        self.hasher.update(bytes);
        Ok(())
    }

    pub(crate) fn finish(&self) -> String {
        hex_digest(&self.hasher)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct VerifiedCanonicalEvent {
    pub(crate) event: CashFinancialEventV1,
    pub(crate) canonical_bytes: Vec<u8>,
    pub(crate) payload_digest: String,
}

pub(crate) fn verify_canonical_event_payload(
    bytes: &[u8],
    context: &CanonicalContext,
) -> Result<VerifiedCanonicalEvent, SinkError> {
    let event: CashFinancialEventV1 =
        serde_json::from_slice(bytes).map_err(|_| SinkError::Stage {
            stage: "canonicalize",
            code: "schema",
            event_id: "<payload>".into(),
        })?;
    let canonical = canonical_bytes(&event)?;
    if canonical.as_slice() != bytes {
        return Err(SinkError::Stage {
            stage: "canonicalize",
            code: "noncanonical",
            event_id: event.event_id,
        });
    }
    let payload_digest = payload_digest(&event, context)?;
    Ok(VerifiedCanonicalEvent {
        event,
        canonical_bytes: canonical,
        payload_digest,
    })
}

#[derive(Serialize)]
struct IdentityRecord<'a> {
    schema: &'static str,
    domain_key: &'a str,
    event_id: &'a str,
    payload: &'a str,
}

pub struct CashEventSink {
    conn: Connection,
    mode: RetentionMode,
    context: CanonicalContext,
    hasher: CanonicalEventDigest,
    count: u64,
    detail_rows: u64,
    fail_next_append: bool,
}
impl fmt::Debug for CashEventSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CashEventSink")
            .field("mode", &self.mode)
            .field("count", &self.count)
            .field("detail_rows", &self.detail_rows)
            .field("context", &self.context)
            .finish()
    }
}

impl CashEventSink {
    pub fn open(path: impl AsRef<Path>, mode: RetentionMode) -> Result<Self, SinkError> {
        Self::open_with_context(path, mode, CanonicalContext::default())
    }
    pub fn open_with_context(
        path: impl AsRef<Path>,
        mode: RetentionMode,
        context: CanonicalContext,
    ) -> Result<Self, SinkError> {
        let conn = Connection::open(path).map_err(|_| Self::stage("open", "sqlite", "<open>"))?;
        // This is an unpublished run-local sink. Keep each event atomic without
        // forcing a durable rollback-journal sync for every valuation event.
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL;")
            .map_err(|_| Self::stage("open", "sqlite_wal", "<open>"))?;
        conn.execute_batch("CREATE TABLE IF NOT EXISTS cash_financial_event_v1 (domain_key TEXT PRIMARY KEY NOT NULL,payload_digest TEXT NOT NULL,event_id TEXT NOT NULL,effective_time_decimal TEXT NOT NULL,sequence_decimal TEXT NOT NULL,record_kind TEXT NOT NULL,payload_json BLOB,artifact_locator TEXT,schema TEXT NOT NULL,display_projection_json BLOB); CREATE INDEX IF NOT EXISTS cash_financial_event_v1_event_id ON cash_financial_event_v1(event_id);").map_err(|_| Self::stage("schema", "sqlite", "<schema>"))?;
        let hasher = CanonicalEventDigest::new(&context)?;
        Ok(Self {
            conn,
            mode,
            context,
            hasher,
            count: 0,
            detail_rows: 0,
            fail_next_append: false,
        })
    }
    pub fn mode(&self) -> RetentionMode {
        self.mode
    }
    pub fn context(&self) -> &CanonicalContext {
        &self.context
    }
    pub fn with_context_if_empty(mut self, context: CanonicalContext) -> Result<Self, SinkError> {
        if self.context == CanonicalContext::default() {
            self.context = context;
            self.hasher = CanonicalEventDigest::new(&self.context)?;
        }
        Ok(self)
    }
    pub fn fail_next_append_for_test(&mut self) {
        self.fail_next_append = true;
    }
    pub fn preflight(&self, event: &CashFinancialEventV1) -> Result<SinkOutcome, SinkError> {
        let digest = payload_digest(event, &self.context)?;
        self.preflight_keys(&keys(event), &digest, &event.event_id)
    }
    pub fn append(&mut self, event: CashFinancialEventV1) -> Result<SinkOutcome, SinkError> {
        self.append_with_projection(event, None)
    }
    /// Display metadata shares the original event transaction; it is excluded from canonical bytes/digest.
    pub fn append_with_projection(
        &mut self,
        event: CashFinancialEventV1,
        projection: Option<&serde_json::Value>,
    ) -> Result<SinkOutcome, SinkError> {
        let projection_bytes = projection
            .map(serde_json::to_vec)
            .transpose()
            .map_err(|_| Self::stage("projection", "json", &event.event_id))?;
        let outcome = self.preflight(&event)?;
        if outcome == SinkOutcome::DuplicateNoop {
            return Ok(outcome);
        }
        if self.fail_next_append {
            self.fail_next_append = false;
            return Err(Self::stage("append", "injected_failure", &event.event_id));
        }
        let digest = payload_digest(&event, &self.context)?;
        let bytes = canonical_bytes(&event)?;
        let tx = self
            .conn
            .transaction()
            .map_err(|_| Self::stage("insert", "sqlite", &event.event_id))?;
        let payload: Option<Vec<u8>> = (self.mode == RetentionMode::Full).then_some(bytes.clone());
        for (key, kind) in keys_with_kind(&event) {
            tx.execute("INSERT INTO cash_financial_event_v1 (domain_key,payload_digest,event_id,effective_time_decimal,sequence_decimal,record_kind,payload_json,artifact_locator,schema) VALUES (?1,?2,?3,?4,?5,?6,?7,NULL,?8)", params![key, digest, event.event_id, event.effective_time_decimal, event.sequence_decimal, kind, payload, CANONICAL_SCHEMA]).map_err(|_| Self::stage("insert", "sqlite", &event.event_id))?;
        }
        if let Some(bytes) = projection_bytes {
            tx.execute("UPDATE cash_financial_event_v1 SET display_projection_json=?1 WHERE event_id=?2 AND record_kind='event'",params![bytes,event.event_id])
                .map_err(|_|Self::stage("projection","sqlite",&event.event_id))?;
        }
        tx.commit()
            .map_err(|_| Self::stage("commit", "sqlite", &event.event_id))?;
        self.append_digest(&bytes, &event.event_id)?;
        Ok(SinkOutcome::Applied)
    }
    pub fn preflight_identity(
        &self,
        domain_key: &str,
        event_id: &str,
        payload: &str,
    ) -> Result<SinkOutcome, SinkError> {
        let digest = identity_digest(domain_key, event_id, payload)?;
        self.preflight_keys(&[domain_key.to_string()], &digest, event_id)
    }
    pub fn identity_known(&self, domain_key: &str, event_id: &str) -> Result<bool, SinkError> {
        Ok(self.lookup(domain_key, event_id)?.is_some())
    }
    pub fn append_identity(
        &mut self,
        domain_key: &str,
        event_id: &str,
        payload: &str,
    ) -> Result<SinkOutcome, SinkError> {
        let outcome = self.preflight_identity(domain_key, event_id, payload)?;
        if outcome == SinkOutcome::DuplicateNoop {
            return Ok(outcome);
        }
        if self.fail_next_append {
            self.fail_next_append = false;
            return Err(Self::stage("append", "injected_failure", event_id));
        }
        let digest = identity_digest(domain_key, event_id, payload)?;
        self.conn.execute("INSERT INTO cash_financial_event_v1 (domain_key,payload_digest,event_id,effective_time_decimal,sequence_decimal,record_kind,payload_json,artifact_locator,schema) VALUES (?1,?2,?3,'0','0','identity',NULL,NULL,?4)", params![domain_key, digest, event_id, CANONICAL_SCHEMA]).map_err(|_| Self::stage("insert", "sqlite", event_id))?;
        Ok(SinkOutcome::Applied)
    }
    pub fn stream_full(
        &self,
        after_cursor: u64,
        limit: u32,
    ) -> Result<Vec<FullEventRow>, SinkError> {
        if self.mode != RetentionMode::Full {
            return Err(Self::stage("stream", "summary_mode", "<stream>"));
        }
        let after_cursor = i64::try_from(after_cursor)
            .map_err(|_| Self::stage("stream", "cursor_overflow", "<stream>"))?;
        let limit = i64::try_from(limit)
            .map_err(|_| Self::stage("stream", "limit_overflow", "<stream>"))?;
        let mut statement = self.conn.prepare("SELECT rowid,event_id,sequence_decimal,payload_json FROM cash_financial_event_v1 WHERE rowid>?1 AND record_kind='event' AND payload_json IS NOT NULL ORDER BY rowid LIMIT ?2").map_err(|_| Self::stage("stream", "sqlite", "<stream>"))?;
        let rows = statement
            .query_map(params![after_cursor, limit], |row| {
                Ok(FullEventRow {
                    cursor: sqlite_i64_to_u64(row.get(0)?)?,
                    event_id: row.get(1)?,
                    sequence_decimal: row.get(2)?,
                    canonical_payload: row.get(3)?,
                })
            })
            .map_err(|_| Self::stage("stream", "sqlite", "<stream>"))?;
        let mut result = Vec::new();
        for row in rows {
            result.push(row.map_err(|_| Self::stage("stream", "sqlite", "<stream>"))?);
        }
        Ok(result)
    }
    pub fn stream_display_projection(
        &self,
        after_cursor: u64,
        limit: usize,
    ) -> Result<Vec<(u64, String, Option<serde_json::Value>)>, SinkError> {
        let limit =
            u32::try_from(limit).map_err(|_| Self::stage("projection", "limit", "<stream>"))?;
        let page = self.stream_full(after_cursor, limit)?;
        let mut schema = self
            .conn
            .prepare("PRAGMA table_info(cash_financial_event_v1)")
            .map_err(|_| Self::stage("projection", "schema", "<stream>"))?;
        let names = schema
            .query_map([], |row| row.get::<_, String>(1))
            .map_err(|_| Self::stage("projection", "schema", "<stream>"))?
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Self::stage("projection", "schema", "<stream>"))?;
        let available = names.iter().any(|name| name == "display_projection_json");
        let mut result = Vec::with_capacity(page.len());
        for row in page {
            let sql_cursor = i64::try_from(row.cursor)
                .map_err(|_| Self::stage("projection", "cursor", &row.event_id))?;
            let bytes: Option<Vec<u8>> = if available {
                self.conn.query_row("SELECT display_projection_json FROM cash_financial_event_v1 WHERE rowid=?1",[sql_cursor],|record|record.get(0))
                .map_err(|_|Self::stage("projection","read",&row.event_id))?
            } else {
                None
            };
            let value = bytes
                .as_deref()
                .map(serde_json::from_slice)
                .transpose()
                .map_err(|_| Self::stage("projection", "json", &row.event_id))?;
            result.push((row.cursor, row.event_id, value));
        }
        Ok(result)
    }
    pub fn checkpoint(&self) -> Result<(), SinkError> {
        let busy: i64 = self.conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))
            .map_err(|_| Self::stage("checkpoint", "sqlite", "<checkpoint>"))?;
        if busy != 0 {
            return Err(Self::stage("checkpoint", "sqlite_busy", "<checkpoint>"));
        }
        Ok(())
    }
    pub fn persistent_rows(&self) -> Result<u64, SinkError> {
        self.conn
            .query_row("SELECT COUNT(*) FROM cash_financial_event_v1", [], |row| {
                sqlite_i64_to_u64(row.get(0)?)
            })
            .map_err(|_| Self::stage("count_rows", "sqlite", "<rows>"))
    }
    pub fn snapshot(&self) -> SinkSnapshot {
        let digest = if self.count == 0 {
            String::new()
        } else {
            self.hasher.finish()
        };
        SinkSnapshot {
            count: self.count,
            ordered_digest: digest,
            detail_rows: self.detail_rows,
        }
    }
    fn preflight_keys(
        &self,
        keys: &[String],
        digest: &str,
        event_id: &str,
    ) -> Result<SinkOutcome, SinkError> {
        let mut duplicate = false;
        for key in keys {
            match self.lookup(key, event_id)? {
                None => {}
                Some(previous) if previous == digest => duplicate = true,
                Some(_) => return Err(Self::stage("lookup", "event_id_conflict", event_id)),
            }
        }
        Ok(if duplicate {
            SinkOutcome::DuplicateNoop
        } else {
            SinkOutcome::Applied
        })
    }
    fn lookup(&self, key: &str, event_id: &str) -> Result<Option<String>, SinkError> {
        self.conn
            .query_row(
                "SELECT payload_digest FROM cash_financial_event_v1 WHERE domain_key=?1",
                [key],
                |row| row.get(0),
            )
            .optional()
            .map_err(|_| Self::stage("lookup", "sqlite", event_id))
    }
    fn append_digest(&mut self, bytes: &[u8], event_id: &str) -> Result<(), SinkError> {
        self.hasher.append_event(bytes, event_id)?;
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| Self::stage("count", "overflow", event_id))?;
        if self.mode == RetentionMode::Full {
            self.detail_rows = self
                .detail_rows
                .checked_add(1)
                .ok_or_else(|| Self::stage("detail_count", "overflow", event_id))?;
        }
        Ok(())
    }
    fn stage(stage: &'static str, code: &'static str, event_id: &str) -> SinkError {
        SinkError::Stage {
            stage,
            code,
            event_id: event_id.to_string(),
        }
    }
}

fn sqlite_i64_to_u64(value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(0, value))
}

fn keys(event: &CashFinancialEventV1) -> Vec<String> {
    keys_with_kind(event)
        .into_iter()
        .map(|(key, _)| key)
        .collect()
}
fn keys_with_kind(event: &CashFinancialEventV1) -> Vec<(String, &'static str)> {
    let mut keys = vec![(event.domain_key.clone(), "event")];
    if let Some(fill_id) = &event.fill_id {
        keys.push((format!("{}:fill:{fill_id}", event.scope_key), "fill"));
    }
    keys
}
fn canonical_bytes(event: &CashFinancialEventV1) -> Result<Vec<u8>, SinkError> {
    if event.schema != CANONICAL_SCHEMA {
        return Err(SinkError::Stage {
            stage: "canonicalize",
            code: "schema",
            event_id: event.event_id.clone(),
        });
    }
    for value in [
        &event.effective_time_decimal,
        &event.sequence_decimal,
        &event.quantity_decimal,
        &event.price_decimal,
        &event.fee_decimal,
    ] {
        if !is_canonical_decimal(value) {
            return Err(SinkError::Stage {
                stage: "canonicalize",
                code: "decimal",
                event_id: event.event_id.clone(),
            });
        }
    }
    serde_jcs::to_vec(event).map_err(|_| SinkError::Stage {
        stage: "canonicalize",
        code: "jcs",
        event_id: event.event_id.clone(),
    })
}
fn payload_digest(
    event: &CashFinancialEventV1,
    context: &CanonicalContext,
) -> Result<String, SinkError> {
    let bytes = canonical_bytes(event)?;
    let context_bytes = serde_jcs::to_vec(context).map_err(|_| SinkError::Stage {
        stage: "context",
        code: "jcs",
        event_id: event.event_id.clone(),
    })?;
    let mut hasher = Sha256::new();
    hasher.update(CANONICAL_SCHEMA.as_bytes());
    hasher.update((context_bytes.len() as u64).to_be_bytes());
    hasher.update(context_bytes);
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    Ok(hex_digest(&hasher))
}
fn identity_digest(domain_key: &str, event_id: &str, payload: &str) -> Result<String, SinkError> {
    let record = IdentityRecord {
        schema: CANONICAL_SCHEMA,
        domain_key,
        event_id,
        payload,
    };
    let bytes = serde_jcs::to_vec(&record).map_err(|_| SinkError::Stage {
        stage: "identity",
        code: "jcs",
        event_id: event_id.to_string(),
    })?;
    let mut hasher = Sha256::new();
    hasher.update(CANONICAL_SCHEMA.as_bytes());
    hasher.update((bytes.len() as u64).to_be_bytes());
    hasher.update(bytes);
    Ok(hex_digest(&hasher))
}
fn hex_digest(hasher: &Sha256) -> String {
    hasher
        .clone()
        .finalize()
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect()
}
fn is_canonical_decimal(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    let digits = value.strip_prefix('-').unwrap_or(value);
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return false;
    }
    digits == "0" || !digits.starts_with('0')
}

#[path = "execution_journal.rs"]
pub mod execution_journal;

#[cfg(test)]
#[test]
fn stock_action_payload_round_trip() {
    let event: CashFinancialEventV1 = serde_json::from_value(serde_json::json!({
        "schema":"cash_financial_event.v1","scope_key":"scope","domain_key":"scope:event:div",
        "event_id":"div","effective_time_decimal":"1","sequence_decimal":"1",
        "event_kind":"corporate_action","side":"","quantity_decimal":"0","price_decimal":"0",
        "fee_decimal":"0","fill_id":null,
        "corporate_action":{"source_action_id":"source:ex-date:div","source_row_id":"row-1",
            "kind":"dividend_receivable","per_share_money_atoms":"49","split_numerator":1,"split_denominator":1}
    })).unwrap();
    assert_eq!(serde_json::to_value(event).unwrap()["corporate_action"]["source_action_id"], "source:ex-date:div");
}

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashOrderMetadata {
    pub order_source: String,
    pub symbol: String,
    pub parent_settlement_id: String,
    pub net_credit_atoms: i64,
    pub cash_budget_limit_atoms: i64,
    pub reference_source_row_id: String,
    pub reference_available_at: i64,
    pub submitted_at: i64,
    pub activation_at: i64,
    pub held_quantity_atoms: i64,
    pub desired_target_positive: bool,
    pub pending_sell: bool,
}

#[derive(Clone,Debug,PartialEq,Eq,Serialize,Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StockBorrowPayloadV1 {pub schema_version:String,pub session_label:String,pub source_row_id:String}
