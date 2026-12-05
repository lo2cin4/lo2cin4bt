//! One explicit account/cost/clock model for sealed perpetual preparation.
//! This is not public CONFIG admission or a canonical backtest result.
use crate::cash_execution_matcher::{perpetual_financial_snapshot, visit_bound_perpetual_rows, visit_perpetual_rows, PerpetualJournalRow};
use crate::cash_quantity::cash_event_sink::execution_journal::ExecutionJournal;
use crate::cash_execution_matcher::{
    validate_perpetual_result_receipt, DeterministicExecutionCost, ExecutionMatcher,
    PerpetualMatcherSnapshot, PerpetualResultReceipt,
};
use crate::engine_request::EngineRequestV2;
use crate::engine_runtime::PerpetualValuationCut;
use crate::engine_runtime::{
    EngineRuntimeError, PerpetualOpenEligibility,
    PreparedPerpetualPeriod,
};
use crate::perpetual_account::Config;
use crate::MarketDataBundleV3;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::Path;

pub const SCHEMA_V2: &str = "perpetual_execution_spec.v2";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualExecutionSpec {
    pub schema_version: String,
    pub account: Config,
    pub cost: DeterministicExecutionCost,
    pub open_eligibility: PerpetualOpenEligibility,
}

/// Immutable model after validating it against the original strategy request.
#[derive(Clone)]
pub struct ValidatedPerpetualExecutionSpec {
    spec: PerpetualExecutionSpec,
    contract_hash: String,
}

impl ValidatedPerpetualExecutionSpec {
    pub fn spec(&self) -> &PerpetualExecutionSpec {
        &self.spec
    }
    pub fn contract_hash(&self) -> &str {
        &self.contract_hash
    }
}

impl PerpetualExecutionSpec {
    pub fn validate_for_request(
        &self,
        request: &EngineRequestV2,
    ) -> Result<ValidatedPerpetualExecutionSpec, EngineRuntimeError> {
        request
            .validate()
            .map_err(|error| EngineRuntimeError::InvalidRequest(error.to_string()))?;
        if let Some(raw) = request.simulation.perpetual_execution_spec.as_ref() {
            if crate::perpetual_request_contract::decode(raw)? != *self {
                return Err(invalid("prepared model differs from canonical request"));
            }
        }
        self.validate_request_context(request)
    }

    /// Validates the model's context without recursively validating its request.
    pub(crate) fn validate_request_context(
        &self,
        request: &EngineRequestV2,
    ) -> Result<ValidatedPerpetualExecutionSpec, EngineRuntimeError> {
        let identity = &self.account.identity;
        if self.schema_version != SCHEMA_V2
            || request.data_requirements.symbols != vec![identity.instrument.clone()]
            || identity.execution_id != request.request_id
            || identity.candidate_id != request.strategy.strategy_id
            || identity.strategy_id != request.strategy.strategy_id
            || identity.base_currency != request.simulation.account.base_currency
        {
            return Err(invalid("model version or request identity differs"));
        }
        // Reuse the existing exact amount compatibility check. This does not
        // size orders or compute account state from a financial float.
        crate::cash_quantity_contract::validate_starting_balance_compatibility(
            &self.account.initial_wallet.to_string(),
            self.account.scales.money_scale,
            Some(request.simulation.account.starting_balance),
        )
        .map_err(|error| invalid(&error.to_string()))?;
        // The shared matcher/account constructors own all financial validation.
        ExecutionMatcher::new_perpetual(self.account.clone(), self.cost.clone())
            .map_err(|error| invalid(&format!("{error:?}")))?;
        let value = serde_json::to_value(self).map_err(|error| invalid(&error.to_string()))?;
        let bytes = serde_json::to_vec(&value).map_err(|error| invalid(&error.to_string()))?;
        Ok(ValidatedPerpetualExecutionSpec {
            spec: self.clone(),
            contract_hash: format!("{:x}", Sha256::digest(bytes)),
        })
    }
}

/// A period checkpoint, with the explicit execution model bound separately.
/// Public result coverage/index/metrics still require the owning result producer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualExecutionReceipt {
    pub schema_version: String,
    pub result_type: String,
    pub execution_contract_sha256: String,
    pub market_source_binding_sha256: String,
    pub execution_frames: usize,
    pub account_inputs: usize,
    pub terminal_decisions: usize,
    pub delayed_open_decisions: usize,
    pub held_same_target: usize,
    pub actual_fills: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub display_timing: Option<serde_json::Value>,
    pub account_receipt: PerpetualResultReceipt,
}

/// Owns the immutable prepared source and the only model allowed to execute it.
#[derive(Clone)]
pub struct PreparedPerpetualExecution {
    period: PreparedPerpetualPeriod,
    validated: ValidatedPerpetualExecutionSpec,
    market_source_binding: String,
    reject_unsupported_liquidation: bool,
    venue_id: String,
}

pub fn prepare_sealed_perpetual_execution(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    bundle_root: &str,
    spec: &PerpetualExecutionSpec,
) -> Result<PreparedPerpetualExecution, EngineRuntimeError> {
    prepare_sealed_perpetual_execution_with_control(request,manifest,bundle_root,spec,None)
}
pub(crate) fn prepare_sealed_perpetual_execution_with_control(
    request:&EngineRequestV2,manifest:&MarketDataBundleV3,bundle_root:&str,spec:&PerpetualExecutionSpec,
    control:Option<crate::runtime_market_data_view::RuntimeReplayControl<'_>>,
)->Result<PreparedPerpetualExecution,EngineRuntimeError> {
    let validated = spec.validate_for_request(request)?;
    let mut period = crate::engine_runtime::prepare_sealed_perpetual_period_with_policy_control(
        request,
        manifest,
        bundle_root,
        spec.account.clone(),
        spec.open_eligibility,
        control,
    )?;
    let market_source_binding = period.source_binding_hash().to_owned();
    let bound = execution_source_binding(&market_source_binding, validated.contract_hash())?;
    period.bind_execution_context(&market_source_binding, &bound)?;
    Ok(PreparedPerpetualExecution {
        period,
        validated,
        market_source_binding,
        reject_unsupported_liquidation: request.simulation.perpetual_execution_spec.is_some(),
        venue_id: request.simulation.venue.venue_id.clone(),
    })
}

impl PreparedPerpetualExecution {
    pub fn source_binding_hash(&self) -> &str {
        &self.market_source_binding
    }
    pub fn execution_contract_hash(&self) -> &str {
        self.validated.contract_hash()
    }

    /// Creates the configured matcher itself, so callers cannot silently swap
    /// zero fees, slippage, account terms or timing after preparation.
    pub fn execute(self, journal: &Path) -> Result<PerpetualExecutionReceipt, EngineRuntimeError> {
        let matcher = ExecutionMatcher::create_perpetual_journal(
            journal,
            self.validated.spec.account.clone(),
            self.validated.spec.cost.clone(),
            self.period.source_binding_hash(),
        )
        .map_err(|error| EngineRuntimeError::Accounting(format!("perpetual journal: {error:?}")))?;
        self.execute_with_matcher(matcher).map(|(receipt, _)| receipt)
    }

    pub(crate) fn execute_private_run(self, journal: &Path) -> Result<PerpetualExecutionReceipt, EngineRuntimeError> {
        let matcher = ExecutionMatcher::create_perpetual_journal(journal, self.validated.spec.account.clone(),
            self.validated.spec.cost.clone(), self.period.source_binding_hash())
            .map_err(|error| invalid(&format!("perpetual journal: {error:?}")))?;
        matcher.begin_private_perpetual_run()
            .map_err(|error| invalid(&format!("perpetual transaction: {error:?}")))?;
        self.execute_with_matcher(matcher).map(|(receipt, _)| receipt)
    }

    pub(crate) fn execute_scan(self) -> Result<(PerpetualExecutionReceipt, ExecutionJournal), EngineRuntimeError> {
        let matcher = ExecutionMatcher::create_perpetual_scan(self.validated.spec.account.clone(),
            self.validated.spec.cost.clone(), self.period.source_binding_hash())
            .map_err(|error| invalid(&format!("perpetual memory journal: {error:?}")))?;
        let (receipt, matcher) = self.execute_with_matcher(matcher)?;
        let journal = matcher.finish_perpetual_scan()
            .map_err(|error| invalid(&format!("perpetual memory journal: {error:?}")))?;
        Ok((receipt, journal))
    }

    /// Derives complete expected commands/results from the owning sealed source,
    /// original strategy blocks and model, never from an output's own counters.
    pub fn prepare_source_validation(self) -> Result<PerpetualSourceValidation, EngineRuntimeError> {
        self.prepare_source_validation_retained(false)
    }

    pub(crate) fn prepare_source_validation_retained(
        mut self,
        memory: bool,
    ) -> Result<PerpetualSourceValidation, EngineRuntimeError> {
        let config = self.validated.spec.account.clone();
        let cost = self.validated.spec.cost.clone();
        let valuation_cuts = self.period.take_valuation_cuts();
        let window_ns = self.period.account_window_ns();
        let open = if memory { ExecutionMatcher::create_perpetual_scan }
            else { ExecutionMatcher::create_perpetual_verification_journal };
        let matcher = open(config.clone(), cost.clone(), self.period.source_binding_hash())
            .map_err(|error| invalid(&format!("source verification journal: {error:?}")))?;
        let (expected, _) = self.execute_with_matcher(matcher)?;
        Ok(PerpetualSourceValidation {
            expected,
            config,
            cost,
            valuation_cuts,
            window_ns,
        })
    }

    fn execute_with_matcher(
        self,
        matcher: ExecutionMatcher,
    ) -> Result<(PerpetualExecutionReceipt, ExecutionMatcher), EngineRuntimeError> {
        let mut wallets = crate::perpetual_portfolio::singleton_wallet(
            &self.venue_id, matcher,
        );
        let matcher = wallets.values_mut().next().expect("bound single perpetual wallet");
        let frames = self.period.execution_frame_count();
        let terminal_decisions = self.period.terminal_decision_count();
        let delayed = self.period.delayed_open_decision_count();
        let display_timing = Some(self.period.display_timing().clone());
        let outcome = self.period.execute(matcher)?;
        if self.reject_unsupported_liquidation {
            if let Some(cursor) = matcher
                .first_liquidation_checkpoint()
                .map_err(|error| invalid(&format!("liquidation history verification: {error:?}")))?
            {
                return Err(EngineRuntimeError::UnsupportedProfile(format!(
                    "perpetual_liquidation_unsupported: first journal cursor {cursor}"
                )));
            }
        }
        let receipt = PerpetualExecutionReceipt {
            schema_version: "perpetual_execution_receipt.v1".into(),
            result_type: "perpetual_period_checkpoint".into(),
            execution_contract_sha256: self.validated.contract_hash,
            market_source_binding_sha256: self.market_source_binding,
            execution_frames: frames,
            account_inputs: outcome.processed_account_inputs,
            terminal_decisions,
            delayed_open_decisions: delayed,
            display_timing,
            held_same_target: outcome
                .held_same_target
                .iter()
                .filter(|value| **value)
                .count(),
            actual_fills: outcome
                .activations
                .iter()
                .map(|event| event.fills.len())
                .sum(),
            account_receipt: outcome.receipt,
        };
        Ok((receipt, wallets.into_values().next().expect("bound single perpetual wallet")))
    }
}

#[derive(Clone, Copy)]
pub(crate) enum PerpetualJournalView<'a> {
    Durable(&'a Path),
    Scan(&'a ExecutionJournal),
}

/// Constructible only from validated sealed inputs. A complete expected head
/// binds every command and checkpoint, including zero-fill and terminal periods.
/// This is source coverage, not public CONFIG/canonical-index/UI admission.
pub struct PerpetualSourceValidation {
    expected: PerpetualExecutionReceipt,
    config: Config,
    cost: DeterministicExecutionCost,
    valuation_cuts: Vec<PerpetualValuationCut>,
    window_ns: (i64, i64),
}

impl PerpetualSourceValidation {
    pub(crate) fn account_config(&self) -> &Config {
        &self.config
    }
    pub(crate) fn valuation_cuts(&self) -> &[PerpetualValuationCut] {
        &self.valuation_cuts
    }
    pub(crate) fn window_ns(&self) -> (i64, i64) {
        self.window_ns
    }
    pub(crate) fn initial_snapshot(&self) -> Result<PerpetualMatcherSnapshot, EngineRuntimeError> {
        ExecutionMatcher::new_perpetual(self.config.clone(), self.cost.clone())
            .and_then(|matcher| matcher.perpetual_snapshot())
            .map_err(|error| invalid(&format!("initial snapshot: {error:?}")))
    }
    pub(crate) fn visit_verified_rows(
        &self, journal: PerpetualJournalView<'_>, receipt: &PerpetualExecutionReceipt,
        visitor: &mut dyn FnMut(PerpetualJournalRow) -> Result<(), EngineRuntimeError>,
    ) -> Result<(), EngineRuntimeError> {
        let mut visitor_error = None;
        let mut inspect = |row| visitor(row).map_err(|error| {
            visitor_error = Some(error);
            crate::cash_execution_matcher::MatcherError::Journal("result_visitor_stopped")
        });
        let result = match journal {
            PerpetualJournalView::Durable(path) => {
                self.verify(path, receipt)?;
                visit_bound_perpetual_rows(path, &self.config, &self.cost,
                    &receipt.account_receipt.source_binding_sha256, &receipt.account_receipt.journal_head, &mut inspect)
            }
            PerpetualJournalView::Scan(journal) => {
                if receipt != &self.expected {
                    return Err(invalid("complete sealed period differs from expected source execution"));
                }
                let verify = || -> Result<(), crate::cash_execution_matcher::MatcherError> {
                    let mut matcher = ExecutionMatcher::new_perpetual(self.config.clone(), self.cost.clone())?;
                    matcher.replay_committed_perpetual_rows(journal, &receipt.account_receipt.journal_head)?;
                    if perpetual_financial_snapshot(&matcher.perpetual_snapshot()?) != receipt.account_receipt.financial_snapshot {
                        return Err(crate::cash_execution_matcher::MatcherError::Journal("result_receipt_financial_mismatch"));
                    }
                    Ok(())
                };
                verify().map_err(|error| invalid(&format!("complete in-memory period replay: {error:?}")))?;
                visit_perpetual_rows(journal, &self.config, &self.cost, &receipt.account_receipt.journal_head, &mut inspect)
            }
        };
        if let Some(error) = visitor_error { return Err(error); }
        result.map_err(|error| invalid(&format!("verified result rows: {error:?}")))
    }
    pub fn expected_receipt(&self) -> &PerpetualExecutionReceipt {
        &self.expected
    }

    /// Compare source-derived coverage first, then independently replay the
    /// supplied durable operations read-only using the existing financial validator.
    pub fn verify(
        &self,
        journal: &Path,
        receipt: &PerpetualExecutionReceipt,
    ) -> Result<PerpetualMatcherSnapshot, EngineRuntimeError> {
        if receipt != &self.expected {
            return Err(invalid(
                "complete sealed period differs from expected source execution",
            ));
        }
        validate_perpetual_result_receipt(
            journal,
            self.config.clone(),
            self.cost.clone(),
            &self.expected.account_receipt.source_binding_sha256,
            &self.expected.account_receipt.request_hash,
            &self.expected.account_receipt,
        )
        .map_err(|error| invalid(&format!("complete period replay: {error:?}")))
    }
}

/// Verify financial state using the SAME independent journal replay and the
/// owning expected model. Counts are diagnostics; this is not source-coverage
/// validation or public canonical-result admission.
pub fn validate_perpetual_execution_receipt(
    journal: &Path,
    request: &EngineRequestV2,
    expected_spec: &PerpetualExecutionSpec,
    expected_source_binding: &str,
    receipt: &PerpetualExecutionReceipt,
) -> Result<PerpetualMatcherSnapshot, EngineRuntimeError> {
    let validated = expected_spec.validate_for_request(request)?;
    if receipt.schema_version != "perpetual_execution_receipt.v1"
        || receipt.result_type != "perpetual_period_checkpoint"
        || receipt.execution_contract_sha256 != validated.contract_hash()
        || receipt.market_source_binding_sha256 != expected_source_binding
    {
        return Err(invalid("receipt model identity differs"));
    }
    let expected_bound =
        execution_source_binding(expected_source_binding, validated.contract_hash())?;
    validate_perpetual_result_receipt(
        journal,
        expected_spec.account.clone(),
        expected_spec.cost.clone(),
        &expected_bound,
        &request.request_hash,
        &receipt.account_receipt,
    )
    .map_err(|error| invalid(&format!("receipt replay: {error:?}")))
}

fn execution_source_binding(base: &str, model: &str) -> Result<String, EngineRuntimeError> {
    if [base, model]
        .iter()
        .any(|value| value.len() != 64 || !value.bytes().all(|byte| byte.is_ascii_hexdigit()))
    {
        return Err(invalid("execution source hashes are invalid"));
    }
    let bytes = serde_json::to_vec(&("perpetual_execution_source.v1", base, model))
        .map_err(|error| invalid(&error.to_string()))?;
    Ok(format!("{:x}", Sha256::digest(bytes)))
}

fn invalid(message: &str) -> EngineRuntimeError {
    EngineRuntimeError::InvalidRequest(format!("perpetual_execution_spec: {message}"))
}
