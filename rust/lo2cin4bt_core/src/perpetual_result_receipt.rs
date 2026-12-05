//! Account result boundary around the existing journal replay. No second
//! accounting implementation, strategy evaluator, or complete-run admission.
use super::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;

const SCHEMA: &str = "perpetual_account_result_receipt.v1";
const RESULT_TYPE: &str = "perpetual_account_checkpoint";

/// The owning run must retain this receipt independently of the journal.
/// All financial integers are decimal strings for lossless browser transport.
/// This checkpoint may include pending orders; it is not a complete backtest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualResultReceipt {
    pub schema_version: String,
    pub result_type: String,
    pub request_hash: String,
    pub source_binding_sha256: String,
    pub execution_context_sha256: String,
    pub journal_head: JournalHead,
    pub financial_snapshot: Value,
}

fn valid_hash(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|c| c.is_ascii_hexdigit())
}

pub(crate) fn financial_snapshot(snapshot: &PerpetualMatcherSnapshot) -> Value {
    let a = &snapshot.account;
    json!({
        "wallet":a.wallet.to_string(), "quantity":a.quantity.to_string(),
        "entry_basis":a.entry_basis.to_string(), "realized_pnl":a.realized_pnl.to_string(),
        "fees":a.fees.to_string(), "funding_net":a.funding_net.to_string(),
        "mark":a.mark.map(|p|p.to_string()), "unrealized_pnl":a.unrealized_pnl.to_string(),
        "equity":a.equity.to_string(), "initial_margin":a.initial_margin.to_string(),
        "maintenance_margin":a.maintenance_margin.to_string(),
        "available_after_position_margin":a.available_after_position_margin.to_string(),
        "liquidation_required":a.liquidation_required,
        "reserved_margin":snapshot.reserved_margin.to_string(),
        "available_margin":snapshot.available_margin.to_string()
    })
}

fn context_hash(
    config: &perpetual_account::Config,
    cost: &DeterministicExecutionCost,
    source: &str,
) -> Result<String, MatcherError> {
    Ok(format!(
        "{:x}",
        Sha256::digest(perpetual_journal::context(config, cost, source)?)
    ))
}

impl ExecutionMatcher {
    pub fn perpetual_result_receipt(
        &self,
        request_hash: &str,
    ) -> Result<PerpetualResultReceipt, MatcherError> {
        if !valid_hash(request_hash) {
            return Err(MatcherError::Journal("request_hash"));
        }
        self.ensure_journal_healthy()?;
        self.journal.as_ref().ok_or(MatcherError::Journal("not_attached"))?
            .checkpoint_export().map_err(MatcherError::Sink)?;
        let journal_head = self.journal_head()?;
        let AccountPolicy::Perpetual(account) = &self.account else {
            return Err(MatcherError::Journal("perpetual_account_required"));
        };
        let source = self
            .journal_source_sha256
            .as_deref()
            .ok_or(MatcherError::Journal("source_binding_missing"))?;
        Ok(PerpetualResultReceipt {
            schema_version: SCHEMA.into(),
            result_type: RESULT_TYPE.into(),
            request_hash: request_hash.into(),
            source_binding_sha256: source.into(),
            execution_context_sha256: context_hash(
                account.configuration(),
                &self.cost_model,
                source,
            )?,
            journal_head,
            financial_snapshot: financial_snapshot(&self.perpetual_snapshot()?),
        })
    }
}

/// Expected request, source binding, config and cost come from the owning
/// validated run, never from the journal or unchecked result fields. This
/// verifies committed operations only; complete time coverage is a separate
/// responsibility of the future public result producer and validator.
pub fn validate_perpetual_result_receipt(
    journal_path: &Path,
    expected_config: perpetual_account::Config,
    expected_cost: DeterministicExecutionCost,
    expected_source_binding: &str,
    expected_request_hash: &str,
    receipt: &PerpetualResultReceipt,
) -> Result<PerpetualMatcherSnapshot, MatcherError> {
    if !valid_hash(expected_request_hash)
        || receipt.schema_version != SCHEMA
        || receipt.result_type != RESULT_TYPE
        || receipt.request_hash != expected_request_hash
        || receipt.source_binding_sha256 != expected_source_binding
        || receipt.execution_context_sha256
            != context_hash(&expected_config, &expected_cost, expected_source_binding)?
    {
        return Err(MatcherError::Journal("result_receipt_identity"));
    }
    let verified = ExecutionMatcher::replay_perpetual_journal(
        journal_path,
        expected_config,
        expected_cost,
        expected_source_binding,
        receipt.journal_head.clone(),
        true,
    )?;
    let snapshot = verified.perpetual_snapshot()?;
    if receipt.financial_snapshot != financial_snapshot(&snapshot) {
        return Err(MatcherError::Journal("result_receipt_financial_mismatch"));
    }
    Ok(snapshot)
}
