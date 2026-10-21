//! Persistence adapter around the existing matcher, never a second execution path.
use super::*;
use crate::cash_quantity::cash_event_sink::execution_journal::ExecutionJournal;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Command {
    Mark {
        id: String,
        key: EventKey,
        price: Option<Atom>,
    },
    Funding {
        id: String,
        key: EventKey,
        settlement: String,
        numerator: i64,
        scale: u32,
        mark: Atom,
        #[serde(default,skip_serializing_if="Option::is_none")]
        source_provenance: Option<crate::perpetual_account_data::FundingMarkSource>,
    },
    FundingSourceSkip { row:crate::perpetual_account_data::FundingEvent,key:EventKey },
    Admit {
        intent: ExplicitOrderIntent,
        reduce_only: bool,
    },
    Cancel {
        id: String,
        order: String,
        key: EventKey,
        acknowledge: bool,
    },
    Activate {
        event: MatchingEvent,
        bar_open_proxy: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        execution_phase: Option<String>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Outcome {
    Unit,
    Admission(AdmissionReceipt),
    Activation(ActivationOutcome),
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Checkpoint {
    financial: PerpetualMatcherSnapshot,
    changed_orders: BTreeMap<String, OrderState>,
    order_count: usize,
    matching_event_count: usize,
    next_acceptance_sequence: u64,
    next_reducer_sequence: u64,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    outcome: Outcome,
    after: Checkpoint,
}

/// Display adapter over an independently replayed, hash-bound journal. The
/// snapshot remains the original account's result; no prices or P&L are rebuilt.
pub(crate) struct PerpetualJournalRow {
    pub cursor: u64,
    pub operation_key: String,
    pub kind: String,
    pub key: EventKey,
    pub snapshot: PerpetualMatcherSnapshot,
    pub payload: serde_json::Value,
    pub fills: Vec<BTreeMap<String, serde_json::Value>>,
    pub orders: Vec<BTreeMap<String, serde_json::Value>>,
    pub projection_available: bool,
    pub fill_receipts: Vec<Option<crate::perpetual_account::Receipt>>,
}

fn lossless_display(value: serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Number(number) => serde_json::Value::String(number.to_string()),
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.into_iter().map(lossless_display).collect())
        }
        serde_json::Value::Object(values) => serde_json::Value::Object(
            values
                .into_iter()
                .map(|(key, value)| (key, lossless_display(value)))
                .collect(),
        ),
        other => other,
    }
}

pub(crate) fn visit_bound_perpetual_rows(
    path: &Path,
    config: &perpetual_account::Config,
    cost: &DeterministicExecutionCost,
    source: &str,
    expected: &JournalHead,
    visitor: &mut dyn FnMut(PerpetualJournalRow) -> Result<(), MatcherError>,
) -> Result<(), MatcherError> {
    let journal = ExecutionJournal::open_read_only(path, &context(config, cost, source)?, expected)
        .map_err(MatcherError::Sink)?;
    let mut previous_time = None;
    let mut previous_fees: Atom = 0;
    for cursor in 1..=expected.count {
        let raw = journal.row(cursor).map_err(MatcherError::Sink)?;
        let command: Command = serde_json::from_slice(&raw.command)
            .map_err(|_| MatcherError::Journal("command_schema"))?;
        let record: Record = serde_json::from_slice(&raw.record)
            .map_err(|_| MatcherError::Journal("record_schema"))?;
        let (kind, key) = match &command {
            Command::Mark { key, .. } => ("mark", key.clone()),
            Command::Funding { key, .. } => ("funding", key.clone()),
            Command::FundingSourceSkip {key,..} => ("funding_source_skip",key.clone()),
            Command::Admit { intent, .. } => ("admit", intent.submitted_at.clone()),
            Command::Cancel {
                key, acknowledge, ..
            } => (
                if *acknowledge {
                    "cancel_ack"
                } else {
                    "cancel_requested"
                },
                key.clone(),
            ),
            Command::Activate { event, .. } => ("activate", event.key.clone()),
        };
        if previous_time.is_some_and(|time| time > key.effective_time) {
            return Err(MatcherError::Journal("result_time_order"));
        }
        let mut fills = Vec::new();
        let mut fill_receipts = Vec::new();
        let mut projection_available = true;
        let mut order_rows = Vec::new();
        for order in record.after.changed_orders.values() {
            projection_available &= order.submitted.is_some();
            let reason = if let Outcome::Activation(activation) = &record.outcome {
                activation
                    .cancellations
                    .iter()
                    .find(|cancel| cancel.order_id == order.order_id)
                    .map(|cancel| cancel.reason.clone())
            } else {
                None
            };
            let state = if order.canceled > 0 && order.remaining()? == 0 {
                "canceled"
            } else if order.filled == order.requested {
                "filled"
            } else if order.cancel_requested {
                "cancel_requested"
            } else if order.filled > 0 {
                "partially_filled"
            } else {
                "accepted"
            };
            let value = json!({"order_id":order.order_id,"side":order.side,
                "requested_quantity_atoms":order.requested.to_string(),"filled_quantity_atoms":order.filled.to_string(),
                "canceled_quantity_atoms":order.canceled.to_string(),"remaining_quantity_atoms":order.remaining()?.to_string(),
                "submitted_time_ns":order.submitted.as_ref().map(|key|key.effective_time.to_string()),
                "activation_time_ns":order.activation.effective_time.to_string(),
                "event_time_ns":key.effective_time.to_string(),"sequence_decimal":key.sequence.to_string(),
                "state":state,"reason":reason});
            order_rows.push(
                value
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(key, value)| (key.clone(), value.clone()))
                    .collect(),
            );
        }
        let mut charged: Atom = 0;
        if let (Command::Activate { event, .. }, Outcome::Activation(outcome)) =
            (&command, &record.outcome)
        {
            let mut orders = record.after.changed_orders.values().collect::<Vec<_>>();
            orders.sort_by(|a, b| {
                a.acceptance_sequence
                    .cmp(&b.acceptance_sequence)
                    .then_with(|| a.order_id.cmp(&b.order_id))
            });
            for fill in &outcome.fills {
                let index = orders
                    .iter()
                    .position(|order| order.order_id == fill.order_id)
                    .ok_or(MatcherError::Journal("fill_order_missing"))?;
                let order = orders[index];
                // The original shared fee function, using the original executed
                // quantity and price. Independently reconcile to the account delta.
                let fee = fill_fee(fill.price, fill.quantity, &config.scales, &cost.fee)?;
                charged = charged.checked_add(fee).ok_or(MatcherError::InvalidValue)?;
                let value = json!({"fill_id":format!("{}::fill::{}::{}",event.event_id,fill.order_id,index),
                    "order_id":fill.order_id,"side":order.side,"quantity_atoms":fill.quantity.to_string(),
                    "price_atoms":fill.price.to_string(),"raw_price_atoms":event.raw_price.to_string(),
                    "fee_atoms":fee.to_string(),"event_time_ns":key.effective_time.to_string(),
                    "sequence_decimal":key.sequence.to_string(),"prior_capacity_source_id":event.capacity.as_ref().map(|capacity|capacity.source_id.clone()),
                    "prior_capacity_available_ns":event.capacity.as_ref().map(|capacity|capacity.completed_at.effective_time.to_string())});
                let mut value = value;
                if let Command::Activate {execution_phase:Some(phase),..} = &command {value["execution_phase"]=json!(phase);}
                if let Some(receipt) = &fill.account_receipt {
                    if receipt.fee != fee
                        || receipt.closed_quantity.checked_add(receipt.opened_quantity)
                            != Some(fill.quantity)
                    {
                        return Err(MatcherError::Journal("fill_receipt_reconciliation"));
                    }
                    value["account_receipt"] = lossless_display(
                        serde_json::to_value(receipt)
                            .map_err(|_| MatcherError::Journal("receipt_schema"))?,
                    );
                } else {
                    projection_available = false;
                }
                fill_receipts.push(fill.account_receipt.clone());
                fills.push(
                    value
                        .as_object()
                        .unwrap()
                        .iter()
                        .map(|(key, value)| (key.clone(), value.clone()))
                        .collect(),
                );
            }
        }
        if record
            .after
            .financial
            .account
            .fees
            .checked_sub(previous_fees)
            != Some(charged)
        {
            return Err(MatcherError::Journal("result_fill_fee_reconciliation"));
        }
        previous_fees = record.after.financial.account.fees;
        let payload = lossless_display(
            json!({"command":command,"outcome":record.outcome,"changed_orders":record.after.changed_orders}),
        );
        previous_time = Some(key.effective_time);
        visitor(PerpetualJournalRow {
            cursor,
            operation_key: raw.key,
            kind: kind.into(),
            key,
            snapshot: record.after.financial,
            payload,
            fills,
            orders: order_rows,
            projection_available,
            fill_receipts,
        })?;
    }
    // A concurrent writer may not change the journal between replay and export.
    ExecutionJournal::open_read_only(path, &context(config, cost, source)?, expected)
        .map_err(MatcherError::Sink)?;
    Ok(())
}

// Internal lossless JSON contract: sorted object keys, integer decimal literals,
// no floats and no JCS conversion through f64. Public UI atoms remain a later adapter.
fn bytes<T: Serialize>(value: &T) -> Result<Vec<u8>, MatcherError> {
    let value = serde_json::to_value(value).map_err(|_| MatcherError::Journal("serialize"))?;
    serde_json::to_vec(&value).map_err(|_| MatcherError::Journal("serialize"))
}
pub(super) fn context(
    config: &perpetual_account::Config,
    cost: &DeterministicExecutionCost,
    source: &str,
) -> Result<Vec<u8>, MatcherError> {
    if source.len() != 64 || !source.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Err(MatcherError::Journal("sealed_source_sha256"));
    }
    bytes(
        &json!({"schema":"perpetual_execution_context.v1","config":config,"cost":cost,
        "sealed_source_sha256":source,"reservation":"gross_initial_margin_fee_adverse_mark.v1",
        "encoding":"sorted_lossless_integer_json.v1","execution":"shared_ioc.v1"}),
    )
}
impl Command {
    fn operation_key(&self) -> String {
        match self {
            Self::Mark { id, .. } => format!("mark:{id}"),
            Self::Funding { id, .. } => format!("funding:{id}"),
            Self::FundingSourceSkip {row,..}=>format!("funding-source-skip:{}:{}",row.symbol,row.funding_time_ms),
            Self::Admit { intent, .. } => format!("admit:{}", intent.event_id),
            Self::Cancel {
                id, acknowledge, ..
            } => format!("cancel:{acknowledge}:{id}"),
            Self::Activate { event, .. } => format!("activate:{}", event.event_id),
        }
    }
    fn apply(&self, m: &mut ExecutionMatcher) -> Result<Outcome, MatcherError> {
        match self {
            Self::Mark { id, key, price } => m
                .apply_mark_unrecorded(id, key.clone(), *price)
                .map(|_| Outcome::Unit),
            Self::Funding {
                id,
                key,
                settlement,
                numerator,
                scale,
                mark,
                source_provenance,
            } => {
                if let Some(source)=source_provenance {
                    let AccountPolicy::Perpetual(account)=&m.account else {return Err(MatcherError::AccountModelMismatch);};
                    let cfg=account.configuration();
                    let crate::perpetual_account_data::FundingMarkSource::CompletedMarkBarCloseProxy {original_mark_price,mark_bar}=source else {return Err(MatcherError::Journal("funding_source_mode"));};
                    let available=mark_bar.available_at_proxy_ms.checked_mul(1_000_000).ok_or(MatcherError::Journal("funding_source_time"))?;
                    if !original_mark_price.is_empty() || mark_bar.symbol!=cfg.identity.instrument || available>key.effective_time || key.effective_time-available>cfg.max_mark_age_ns {return Err(MatcherError::Journal("funding_proxy_time_or_identity"));}
                    let converted=perpetual_account::Event::from_mark_bar(EventEnvelope {event_id:id.clone(),effective_time:available,sequence:1,identity:cfg.identity.clone()},mark_bar,&cfg.scales).map_err(MatcherError::Perpetual)?;
                    if !matches!(converted.kind,perpetual_account::EventKind::Mark {price} if price==*mark) {return Err(MatcherError::Journal("funding_proxy_price_differs"));}
                }
                m.apply_funding_unrecorded(id,key.clone(),settlement,*numerator,*scale,*mark).map(|_|Outcome::Unit)
            },
            Self::FundingSourceSkip {row,key} => {
                let AccountPolicy::Perpetual(account)=&m.account else {return Err(MatcherError::AccountModelMismatch);};
                let crate::perpetual_account_data::FundingMarkSource::InitialFlatSkip {original_mark_price,window_start_ms}=row.mark_source.as_ref().ok_or(MatcherError::Journal("initial_funding_source_missing"))? else {return Err(MatcherError::Journal("initial_funding_source_mode"));};
                let state=account.snapshot().map_err(MatcherError::Perpetual)?;
                if !original_mark_price.is_empty() || !row.settlement_mark.is_empty() || row.symbol!=account.configuration().identity.instrument || row.funding_time_ms!=*window_start_ms || row.funding_time_ms.checked_mul(1_000_000)!=Some(key.effective_time) || account.last_key().is_some() || state.quantity!=0 || state.funding_net!=0 || state.fees!=0 || !m.orders.is_empty() || !m.seen_matching_events.is_empty() {return Err(MatcherError::Journal("initial_funding_skip_requires_initial_flat"));}
                Ok(Outcome::Unit)
            },
            Self::Admit {
                intent,
                reduce_only,
            } => if *reduce_only {
                m.admit_reduce_only_unrecorded(intent.clone())
            } else {
                m.admit_unrecorded(intent.clone())
            }
            .map(Outcome::Admission),
            Self::Cancel {
                id,
                order,
                key,
                acknowledge,
            } => if *acknowledge {
                m.acknowledge_cancel_unrecorded(order, id, key.clone())
            } else {
                m.request_cancel_unrecorded(order, id, key.clone())
            }
            .map(|_| Outcome::Unit),
            Self::Activate {
                event,
                bar_open_proxy,
                execution_phase,
            } => if execution_phase.as_ref().is_some_and(|p|!matches!(p.as_str(),"open"|"close") || !*bar_open_proxy || !event.event_id.contains(&format!("::{p}::"))) {
                Err(MatcherError::Journal("typed_execution_phase_differs"))
            } else if *bar_open_proxy {
                m.activate_next_bar_open_proxy_unrecorded(event.clone())
            } else {
                m.activate_unrecorded(event.clone())
            }
            .map(Outcome::Activation),
        }
    }
    fn checkpoint(
        &self,
        m: &ExecutionMatcher,
        outcome: &Outcome,
    ) -> Result<Checkpoint, MatcherError> {
        let mut changed_orders = BTreeMap::new();
        let mut add = |id: &str| {
            if let Some(order) = m.orders.get(id) {
                changed_orders.insert(id.to_owned(), order.clone());
            }
        };
        match self {
            Self::Admit { intent, .. } => add(&intent.order_id),
            Self::Cancel { order, .. } => add(order),
            Self::Activate { .. } => {
                if let Outcome::Activation(result) = outcome {
                    for fill in &result.fills {
                        add(&fill.order_id);
                    }
                    for cancel in &result.cancellations {
                        add(&cancel.order_id);
                    }
                }
            }
            _ => {}
        }
        Ok(Checkpoint {
            financial: m.perpetual_snapshot()?,
            changed_orders,
            order_count: m.orders.len(),
            matching_event_count: m.seen_matching_events.len(),
            next_acceptance_sequence: m.next_acceptance_sequence,
            next_reducer_sequence: m.next_reducer_sequence,
        })
    }
}
impl ExecutionMatcher {
    /// Source-coverage verification only; ordinary results still use the
    /// durable create-new journal. Financial operations are unchanged.
    pub(crate) fn create_perpetual_verification_journal(
        config: perpetual_account::Config,
        cost: DeterministicExecutionCost,
        sealed_source_sha256: &str,
    ) -> Result<Self, MatcherError> {
        let context = context(&config, &cost, sealed_source_sha256)?;
        let mut m = Self::new_perpetual(config, cost)?;
        m.journal = Some(ExecutionJournal::create_temporary(&context).map_err(MatcherError::Sink)?);
        m.journal_source_sha256 = Some(sealed_source_sha256.into());
        Ok(m)
    }

    pub fn create_perpetual_journal(
        path: impl AsRef<Path>,
        config: perpetual_account::Config,
        cost: DeterministicExecutionCost,
        sealed_source_sha256: &str,
    ) -> Result<Self, MatcherError> {
        let context = context(&config, &cost, sealed_source_sha256)?;
        let mut m = Self::new_perpetual(config, cost)?;
        m.journal =
            Some(ExecutionJournal::create(path.as_ref(), &context).map_err(MatcherError::Sink)?);
        m.journal_source_sha256 = Some(sealed_source_sha256.into());
        Ok(m)
    }
    /// `expected` must come from the owning run's independently retained receipt.
    /// Never infer acceptance from an untrusted database's own current head.
    pub fn resume_perpetual_journal(
        path: impl AsRef<Path>,
        config: perpetual_account::Config,
        cost: DeterministicExecutionCost,
        sealed_source_sha256: &str,
        expected: JournalHead,
    ) -> Result<Self, MatcherError> {
        Self::replay_perpetual_journal(
            path.as_ref(),
            config,
            cost,
            sealed_source_sha256,
            expected,
            false,
        )
    }
    pub(super) fn replay_perpetual_journal(
        path: &Path,
        config: perpetual_account::Config,
        cost: DeterministicExecutionCost,
        sealed_source_sha256: &str,
        expected: JournalHead,
        read_only: bool,
    ) -> Result<Self, MatcherError> {
        let context = context(&config, &cost, sealed_source_sha256)?;
        let mut m = Self::new_perpetual(config, cost)?;
        let open = if read_only {
            ExecutionJournal::open_read_only
        } else {
            ExecutionJournal::open
        };
        let journal = open(path, &context, &expected).map_err(MatcherError::Sink)?;
        for cursor in 1..=expected.count {
            let row = journal.row(cursor).map_err(MatcherError::Sink)?;
            let command: Command = serde_json::from_slice(&row.command)
                .map_err(|_| MatcherError::Journal("command_schema"))?;
            if command.operation_key() != row.key || bytes(&command)? != row.command {
                return Err(MatcherError::Journal("command_canonical"));
            }
            let mut outcome = command.apply(&mut m)?;
            let mut after = command.checkpoint(&m, &outcome)?;
            let stored: Record = serde_json::from_slice(&row.record)
                .map_err(|_| MatcherError::Journal("record_schema"))?;
            if let (Outcome::Activation(actual), Outcome::Activation(previous)) =
                (&mut outcome, &stored.outcome)
            {
                for (fill, old) in actual.fills.iter_mut().zip(&previous.fills) {
                    if old.account_receipt.is_none() {
                        fill.account_receipt = None;
                    }
                }
            }
            for (id, order) in &mut after.changed_orders {
                if stored
                    .after
                    .changed_orders
                    .get(id)
                    .is_some_and(|previous| previous.submitted.is_none())
                {
                    order.submitted = None;
                }
            }
            if bytes(&Record { outcome, after })? != row.record {
                return Err(MatcherError::Journal("replay_result_mismatch"));
            }
        }
        // A concurrent writer must not slip between verification and recovery.
        let fresh = open(path, &context, &expected).map_err(MatcherError::Sink)?;
        // Read-only verification cannot accidentally return a writable matcher.
        if !read_only {
            m.journal = Some(fresh);
        }
        m.journal_source_sha256 = Some(sealed_source_sha256.into());
        Ok(m)
    }
    pub fn journal_head(&self) -> Result<JournalHead, MatcherError> {
        self.ensure_journal_healthy()?;
        self.journal
            .as_ref()
            .map(|j| j.head())
            .ok_or(MatcherError::Journal("not_attached"))
    }

    /// Inspect every committed account state, including a deficit that later
    /// recovers. A terminal snapshot alone cannot authorize a no-liquidation run.
    pub(crate) fn first_liquidation_checkpoint(&self) -> Result<Option<u64>, MatcherError> {
        self.ensure_journal_healthy()?;
        let journal = self
            .journal
            .as_ref()
            .ok_or(MatcherError::Journal("not_attached"))?;
        for cursor in 1..=journal.head().count {
            let row = journal.row(cursor).map_err(MatcherError::Sink)?;
            let record: Record = serde_json::from_slice(&row.record)
                .map_err(|_| MatcherError::Journal("record_schema"))?;
            if record.after.financial.account.liquidation_required {
                return Ok(Some(cursor));
            }
        }
        Ok(None)
    }
    pub(super) fn ensure_journal_healthy(&self) -> Result<(), MatcherError> {
        if self.journal_failed {
            Err(MatcherError::Journal("commit_failed_reopen_required"))
        } else {
            Ok(())
        }
    }
    fn journal_command(&mut self, command: Command) -> Result<Outcome, MatcherError> {
        self.ensure_journal_healthy()?;
        if self.journal.is_none() {
            return command.apply(self);
        }
        let key = command.operation_key();
        let encoded = bytes(&command)?;
        if let Some(record) = self
            .journal
            .as_ref()
            .unwrap()
            .lookup(&key, &encoded)
            .map_err(MatcherError::Sink)?
        {
            let previous: Record = serde_json::from_slice(&record)
                .map_err(|_| MatcherError::Journal("record_schema"))?;
            // Preserve matching no-op semantics: a retry cannot emit fills again.
            return Ok(match previous.outcome {
                Outcome::Activation(_) => Outcome::Activation(ActivationOutcome {
                    fills: vec![],
                    cancellations: vec![],
                    consumed_capacity: 0,
                }),
                other => other,
            });
        }
        let outcome = command.apply(self)?;
        let committed = (|| {
            let after = command.checkpoint(self, &outcome)?;
            let record = bytes(&Record {
                outcome: outcome.clone(),
                after,
            })?;
            self.journal
                .as_mut()
                .unwrap()
                .append(&key, &encoded, &record)
                .map_err(MatcherError::Sink)
        })();
        if let Err(error) = committed {
            // State was evaluated but not durably acknowledged: never expose or
            // continue it. Reopen reconstructs exclusively committed operations.
            self.journal_failed = true;
            return Err(error);
        }
        Ok(outcome)
    }
    pub fn apply_mark(
        &mut self,
        event_id: &str,
        key: EventKey,
        price: Option<Atom>,
    ) -> Result<(), MatcherError> {
        self.journal_command(Command::Mark {
            id: event_id.into(),
            key,
            price,
        })
        .map(|_| ())
    }
    pub fn apply_funding(
        &mut self,
        event_id: &str,
        key: EventKey,
        settlement_id: &str,
        rate_numerator: i64,
        rate_scale: u32,
        mark_price: Atom,
    ) -> Result<(), MatcherError> {
        self.journal_command(Command::Funding {
            id: event_id.into(),
            key,
            settlement: settlement_id.into(),
            numerator: rate_numerator,
            scale: rate_scale,
            mark: mark_price,
            source_provenance:None,
        })
        .map(|_| ())
    }
    pub(crate) fn apply_funding_with_source(&mut self,event_id:&str,key:EventKey,settlement_id:&str,rate_numerator:i64,rate_scale:u32,mark_price:Atom,source_provenance:Option<crate::perpetual_account_data::FundingMarkSource>)->Result<(),MatcherError> {
        self.journal_command(Command::Funding {id:event_id.into(),key,settlement:settlement_id.into(),numerator:rate_numerator,scale:rate_scale,mark:mark_price,source_provenance}).map(|_|())
    }
    pub(crate) fn record_initial_funding_skip(&mut self,row:crate::perpetual_account_data::FundingEvent,key:EventKey)->Result<(),MatcherError> {
        self.journal_command(Command::FundingSourceSkip {row,key}).map(|_|())
    }
    pub fn admit(&mut self, intent: ExplicitOrderIntent) -> Result<AdmissionReceipt, MatcherError> {
        self.admit_recorded(intent, false)
    }
    pub fn admit_reduce_only(
        &mut self,
        intent: ExplicitOrderIntent,
    ) -> Result<AdmissionReceipt, MatcherError> {
        self.admit_recorded(intent, true)
    }
    fn admit_recorded(
        &mut self,
        intent: ExplicitOrderIntent,
        reduce_only: bool,
    ) -> Result<AdmissionReceipt, MatcherError> {
        match self.journal_command(Command::Admit {
            intent,
            reduce_only,
        })? {
            Outcome::Admission(r) => Ok(r),
            _ => Err(MatcherError::Journal("outcome_kind")),
        }
    }
    pub fn request_cancel(
        &mut self,
        order_id: &str,
        event_id: &str,
        key: EventKey,
    ) -> Result<(), MatcherError> {
        self.journal_command(Command::Cancel {
            id: event_id.into(),
            order: order_id.into(),
            key,
            acknowledge: false,
        })
        .map(|_| ())
    }
    pub fn acknowledge_cancel(
        &mut self,
        order_id: &str,
        event_id: &str,
        key: EventKey,
    ) -> Result<(), MatcherError> {
        self.journal_command(Command::Cancel {
            id: event_id.into(),
            order: order_id.into(),
            key,
            acknowledge: true,
        })
        .map(|_| ())
    }
    pub fn activate(&mut self, event: MatchingEvent) -> Result<ActivationOutcome, MatcherError> {
        self.activate_recorded(event, false)
    }
    pub fn activate_next_bar_open_proxy(
        &mut self,
        event: MatchingEvent,
    ) -> Result<ActivationOutcome, MatcherError> {
        self.activate_recorded(event, true)
    }
    /// Declared scheduled bar outcomes share the same IOC lifecycle as open proxies.
    pub fn activate_scheduled_bar_proxy(&mut self, event: MatchingEvent) -> Result<ActivationOutcome, MatcherError> {
        self.activate_recorded(event, true)
    }
    pub(crate) fn activate_typed_perpetual_bar_proxy(&mut self,event:MatchingEvent,phase:&str)->Result<ActivationOutcome,MatcherError> {
        match self.journal_command(Command::Activate {event,bar_open_proxy:true,execution_phase:Some(phase.into())})? {
            Outcome::Activation(r)=>Ok(r),_=>Err(MatcherError::Journal("outcome_kind")),
        }
    }
    fn activate_recorded(
        &mut self,
        event: MatchingEvent,
        bar_open_proxy: bool,
    ) -> Result<ActivationOutcome, MatcherError> {
        match self.journal_command(Command::Activate {
            event,
            bar_open_proxy,
            execution_phase: None,
        })? {
            Outcome::Activation(r) => Ok(r),
            _ => Err(MatcherError::Journal("outcome_kind")),
        }
    }
}

#[cfg(test)]
mod liquidation_history_tests {
    use super::*;

    fn config() -> perpetual_account::Config {
        perpetual_account::Config {
            identity: ReducerIdentity {
                execution_id: "liquidation-history".into(),
                candidate_id: "candidate".into(),
                account_id: "account".into(),
                strategy_id: "generic".into(),
                base_currency: "USDT".into(),
                instrument: "ANYUSDT".into(),
            },
            scales: ScaleSpec {
                money_scale: 2,
                price_scale: 2,
                quantity_scale: 0,
                money_increment: 1,
                price_increment: 1,
                quantity_increment: 1,
            },
            initial_wallet: 10000,
            initial_margin_bps: 2500,
            maintenance_margin_bps: 500,
            terms_policy: "explicit-fixed-margin".into(),
            max_mark_age_ns: 1000,
            same_timestamp: perpetual_account::SameTimestampPolicy::FundingBeforeFill,
            max_events: 1000,
        }
    }
    fn key(time: i64) -> EventKey {
        EventKey {
            effective_time: time,
            sequence: time as u64,
        }
    }
    fn order(id: &str, side: Side, quantity: Atom, time: i64, price: Atom) -> ExplicitOrderIntent {
        ExplicitOrderIntent { cash_budget_limit_atoms: None, order_metadata: None,
            event_id: format!("submit-{id}"),
            order_id: id.into(),
            side,
            quantity,
            submitted_at: key(time),
            activation: key(time + 10),
            reference: ReferenceQuote {
                price,
                available_at: key(time),
                identity: config().identity,
            },
            time_in_force: TimeInForce::IocMarket,
        }
    }
    fn market(id: &str, time: i64, raw_price: Atom, quantity: Atom) -> MatchingEvent {
        MatchingEvent {
            event_id: id.into(),
            key: key(time),
            raw_price,
            capacity: Some(PriorCompletedCapacity {
                quantity,
                completed_at: key(time - 1),
                source_id: format!("prior-{id}"),
                identity: config().identity,
            }),
            identity: config().identity,
        }
    }

    #[test]
    fn recovered_terminal_snapshot_does_not_erase_earlier_liquidation() {
        for side in [Side::Buy, Side::Sell] {
            let directory = tempfile::tempdir().unwrap();
            let mut matcher = ExecutionMatcher::create_perpetual_journal(
                directory.path().join("period.sqlite"),
                config(),
                DeterministicExecutionCost::zero(),
                &"a".repeat(64),
            )
            .unwrap();
            matcher.apply_mark("initial", key(1), Some(10000)).unwrap();
            matcher.admit(order("position", side, 4, 2, 10000)).unwrap();
            matcher.activate(market("entry", 20, 10000, 4)).unwrap();
            assert_eq!(matcher.first_liquidation_checkpoint().unwrap(), None);
            let adverse = if side == Side::Buy { 7000 } else { 13000 };
            matcher
                .apply_mark("adverse", key(21), Some(adverse))
                .unwrap();
            assert!(
                matcher
                    .perpetual_snapshot()
                    .unwrap()
                    .account
                    .liquidation_required
            );
            let first = matcher.journal_head().unwrap().count;
            matcher
                .apply_mark("recovery", key(22), Some(10000))
                .unwrap();
            assert!(
                !matcher
                    .perpetual_snapshot()
                    .unwrap()
                    .account
                    .liquidation_required
            );
            assert_eq!(matcher.first_liquidation_checkpoint().unwrap(), Some(first));
        }
    }

    #[test]
    fn liquidation_history_requires_healthy_attached_journal() {
        let matcher =
            ExecutionMatcher::new_perpetual(config(), DeterministicExecutionCost::zero()).unwrap();
        assert!(matcher.first_liquidation_checkpoint().is_err());
        let matcher = ExecutionMatcher::create_perpetual_verification_journal(
            config(),
            DeterministicExecutionCost::zero(),
            &"a".repeat(64),
        )
        .unwrap();
        assert_eq!(matcher.first_liquidation_checkpoint().unwrap(), None);
    }
}
