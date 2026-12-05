use crate::bar_aggregation::{parse_utc_nanos, SourceBarView};
use crate::computed_fields::{materialize_computed_field_specs, returns::simple_return};
use crate::daily_rank::evaluate_condition;
use crate::engine_request::EvaluationStartModeV1;
#[cfg(test)]
use crate::engine_request::MarketDataBundleV2;
use crate::market_data_kernel::MarketDataBundleV3;
use crate::runtime_input_roles::analyze_strategy_input_roles;
use crate::runtime_market_data_view::{
    validate_v3_reference_identity_binding, RuntimeMarketDataBundle,
    RuntimeMarketDataOperationCounts, RuntimeMarketDataTableKind, RuntimeReplayControl,
};
use crate::runtime_projection_interval::{
    plan_projection_interval_batch_union_for_labels, plan_projection_interval_for_labels,
    requested_projection_labels_for_request,
};
use crate::runtime_route::{
    classify_runtime_route as classify_route, is_single_asset_signal_request, RuntimeRoute,
    RuntimeRouteError,
};
use crate::{
    aggregate_time_bars, run_calendar_overlay_batch,
    run_daily_rank_accounting_batch, run_single_asset_calendar_same_session_batch,
    AccountingConfig, AccountingInput, AccountingRiskGateConfig, AggregationRequest,
    BarAggregationError, BarAlignment as RuntimeBarAlignment, BarPriceBasisV1,
    BarSpec as RuntimeBarSpec, BarStreamSourceV1, BarTimeExpectedAggregationLineage,
    BarTimeExpectedDecisionEvidence, BarTimeTrustedActionEvidence, BarTimestampConventionV1,
    BarUnit as RuntimeBarUnit, CalendarOverlayBatchInput, CalendarSameSessionBatchInput,
    CalendarSameSessionCandidateInput, CheckpointInput, ContractBarAlignmentV1, ContractBarSpecV1,
    ContractBarUnitV1, DailyRankBatchCandidateInput, DailyRankBatchInput, DailyRankConditionInput,
    DailyRankFeatureSpec, DecisionPlanV1, DerivedBar, EmptyBarPolicyV1, EngineRequestV2,
    ExecutionBarIndex, FinalPartialBarPolicyV1, MarketDataIndexKind,
    PartialBarPolicy as RuntimePartialBarPolicy, PartialBarPolicyV1, ResetTimerBatchInput,
    ResetTimerCandidateInput, SessionWindow, SingleAssetPositionDecisionBatchInput,
    SingleAssetPositionDecisionCandidateInput, SingleAssetSignalBatchInput,
    SingleAssetSignalCandidateInput, SourceBar, TimelineAccountingConfig, TimelinePositionPolicy,
};
use chrono::NaiveDate;
use polars::prelude::*;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
use thiserror::Error;

mod runtime_table_access;
use runtime_table_access::*;
mod accounting_inputs;
mod cash_runtime_v230;
pub(crate) use cash_runtime_v230::portfolio::cash_sources::event_window::validate_window_contract;

pub(crate) fn supports_preopen_reference_actions(request: &EngineRequestV2) -> bool {
    position_decision::is_preopen_reference_signal_actions(request)
}

pub(crate) mod cash_corporate_actions;
mod cash_reinvestment;
use accounting_inputs::*;
mod bar_time_audit;
use bar_time_audit::*;
mod runtime_stream_columns;
use runtime_stream_columns::*;
mod batch_plans;
mod candidate_workers;
mod perpetual_batch;
use batch_plans::*;
mod calendar_execution;
use calendar_execution::*;
mod decision_bar_graph;
use decision_bar_graph::*;
mod dependency_readiness;
mod execution_identity;
use execution_identity::*;
pub(crate) mod position_decision;
use position_decision::*;
pub use position_decision::{prepare_position_target_series, PositionTargetSeries};
#[path = "engine_runtime/target_compiler/perpetual.rs"]
mod perpetual_sources;
mod perpetual_timeline;
pub(crate) use perpetual_sources::validate_timeline_actions as validate_perpetual_timeline_actions;
mod perpetual_preparation;
pub(crate) use perpetual_preparation::{PerpetualValuationCut,prepare_sealed_perpetual_period_with_policy_control};
pub use perpetual_preparation::{
    prepare_sealed_perpetual_period, prepare_sealed_perpetual_period_with_policy,
    PerpetualOpenEligibility, PreparedPerpetualPeriod,
};
mod projection_admission;
pub(crate) use projection_admission::*;
mod rank_signal_execution;
use rank_signal_execution::*;
mod request_projection;
use request_projection::*;
mod workflow_window;
use workflow_window::*;
pub(crate) use workflow_window::{
    evaluation_seed_context, validate_workflow_window, EvaluationSeedContext,
};

#[cfg(test)]
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EngineRequestExecutionInput {
    pub engine_request: EngineRequestV2,
    pub market_data_bundle: MarketDataBundleV2,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
}

#[cfg(test)]
#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EngineRequestBatchExecutionInput {
    pub engine_requests: Vec<EngineRequestV2>,
    pub market_data_bundle: MarketDataBundleV2,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineRequestExecutionV3Input {
    pub engine_request: EngineRequestV2,
    pub market_data_bundle: MarketDataBundleV3,
    pub market_data_bundle_root: String,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EngineRequestBatchExecutionV3Input {
    pub engine_requests: Vec<EngineRequestV2>,
    pub market_data_bundle: MarketDataBundleV3,
    pub market_data_bundle_root: String,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    #[serde(default)]
    pub result_materialization: ResultMaterializationV1,
    #[serde(default)]
    pub workload_plan: Option<Value>,
    #[serde(default)]
    pub candidate_artifact_run_ids: Option<BTreeMap<String,String>>,
}

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ResultMaterializationV1 {
    #[default]
    Full,
    SummaryOnly,
}

#[derive(Clone)]
struct RuntimeEngineRequestExecutionInput {
    engine_request: EngineRequestV2,
    market_data_bundle: RuntimeMarketDataBundle,
    artifact_output_dir: Option<String>,
    artifact_run_id: Option<String>,
}

#[derive(Clone)]
struct RuntimeEngineRequestBatchExecutionInput {
    engine_requests: Vec<EngineRequestV2>,
    market_data_bundle: RuntimeMarketDataBundle,
    source_domain: Option<RuntimeSourceDomainBatchContext>,
    artifact_output_dir: Option<String>,
    artifact_run_id: Option<String>,
    result_materialization: ResultMaterializationV1,
}

pub(crate) struct BatchExecutionControl<'a> {
    pub(crate) request_id: &'a str,
    pub(crate) candidate_total: usize,
    pub(crate) row_count: usize,
    pub(crate) chunk_size: usize,
    pub(crate) started: Instant,
    pub(crate) canceled: &'a dyn Fn() -> bool,
    pub(crate) progress: &'a dyn Fn(Value),
    pub(crate) phase_timing_enabled: bool,
}

impl<'a> BatchExecutionControl<'a> {
    pub(crate) fn disabled(candidate_total: usize, row_count: usize) -> Self {
        fn never_cancel() -> bool {
            false
        }
        fn ignore_progress(_: Value) {}

        Self {
            request_id: "legacy-batch",
            candidate_total,
            row_count,
            chunk_size: candidate_total.max(1),
            started: Instant::now(),
            canceled: &never_cancel,
            progress: &ignore_progress,
            phase_timing_enabled: false,
        }
    }

    pub(crate) fn check_canceled(&self) -> Result<(), EngineRuntimeError> {
        if (self.canceled)() {
            Err(EngineRuntimeError::Canceled)
        } else {
            Ok(())
        }
    }

    pub(crate) fn emit_candidate_progress(&self, candidate_completed: usize) {
        let chunk_total = self
            .candidate_total
            .saturating_add(self.chunk_size.saturating_sub(1))
            / self.chunk_size.max(1);
        let chunk_index = candidate_completed.saturating_add(self.chunk_size.saturating_sub(1))
            / self.chunk_size.max(1);
        (self.progress)(serde_json::json!({
            "request_id": self.request_id,
            "stage": "backtester",
            "candidate_completed": candidate_completed,
            "candidate_total": self.candidate_total,
            "rows_processed": candidate_completed.saturating_mul(self.row_count),
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
            "last_heartbeat_at": chrono::Utc::now().to_rfc3339(),
            "chunk_index": chunk_index,
            "chunk_total": chunk_total,
        }));
    }

    pub(crate) fn emit_signal_preparation_progress(&self, candidate_evaluated: usize) {
        let chunk_total = self
            .candidate_total
            .saturating_add(self.chunk_size.saturating_sub(1))
            / self.chunk_size.max(1);
        let chunk_index = candidate_evaluated.saturating_add(self.chunk_size.saturating_sub(1))
            / self.chunk_size.max(1);
        (self.progress)(serde_json::json!({
            "request_id": self.request_id,
            "stage": "backtester",
            "phase": "computed_signals",
            "candidate_evaluated": candidate_evaluated,
            "candidate_total": self.candidate_total,
            "rows_processed": candidate_evaluated.saturating_mul(self.row_count),
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
            "last_heartbeat_at": chrono::Utc::now().to_rfc3339(),
            "chunk_index": chunk_index,
            "chunk_total": chunk_total,
        }));
    }

    pub(crate) fn emit_post_candidate_phase_timing(&self, phase: &str, phase_elapsed_ms: u128) {
        if !self.phase_timing_enabled {
            return;
        }
        (self.progress)(serde_json::json!({
            "request_id": self.request_id,
            "stage": "backtester",
            "phase": phase,
            "candidate_completed": self.candidate_total,
            "candidate_total": self.candidate_total,
            "rows_processed": self.candidate_total.saturating_mul(self.row_count),
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
            "phase_elapsed_ms": phase_elapsed_ms as u64,
            "last_heartbeat_at": chrono::Utc::now().to_rfc3339(),
        }));
    }

    pub(crate) fn emit_phase_timing(&self, phase: &str, phase_started: Instant) {
        if !self.phase_timing_enabled {
            return;
        }
        (self.progress)(serde_json::json!({
            "request_id": self.request_id,
            "stage": "backtester",
            "phase": phase,
            "candidate_completed": 0,
            "candidate_total": self.candidate_total,
            "rows_processed": 0,
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
            "phase_elapsed_ms": phase_started.elapsed().as_millis() as u64,
            "last_heartbeat_at": chrono::Utc::now().to_rfc3339(),
        }));
    }
}

#[derive(Clone)]
struct RuntimeSourceDomainBatchContext {
    plan_keys: Vec<String>,
    bundles: BTreeMap<String, RuntimeMarketDataBundle>,
}

#[derive(Debug, Clone)]
struct ResetTimerSpec {
    signal_field: String,
    baseline_weights: BTreeMap<String, f64>,
    event_weights: BTreeMap<String, f64>,
    restore_weights: BTreeMap<String, f64>,
    entry_offset_bars: usize,
    entry_phase: String,
    restore_phase: String,
    hold_bars: usize,
}

pub(crate) fn validate_cash_reset_timer(request: &EngineRequestV2) -> Result<(), EngineRuntimeError> {
    cash_runtime_v230::portfolio::cash_sources::validate_cash_reset_timer(request, true)
}

type AssetWeights = BTreeMap<String, f64>;

#[derive(Debug, Clone)]
struct PreparedDecisionBar {
    stream_id: String,
    bar_open_timestamp: String,
    event_timestamp: String,
    available_timestamp: String,
    session_label: String,
    open: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    source_count: usize,
    source_first_execution_sequence: u64,
    source_execution_sequence: u64,
    aggregation_lineage: Vec<BarTimeAggregationLineage>,
    next_execution_index: Option<usize>,
}

#[derive(Debug, Clone)]
struct PreparedRuntimeStreams {
    execution_stream_id: String,
    decision_stream_id: String,
    execution_bars_by_symbol: BTreeMap<String, Vec<SourceBar>>,
    decision_bars_by_symbol: BTreeMap<String, Vec<PreparedDecisionBar>>,
    aggregated: bool,
}

#[derive(Debug, Clone)]
struct PreparedGraphBar {
    bar: SourceBar,
    aggregation_lineage: Vec<BarTimeAggregationLineage>,
}

#[derive(Debug, Clone, Serialize)]
struct BarTimeAudit {
    schema_version: &'static str,
    contract_id: &'static str,
    bar_time_contract_id: String,
    bar_time_contract_hash: String,
    stream_graph_hash: String,
    ordering_contract: &'static str,
    execution_stream_id: String,
    decision_stream_id: String,
    aggregated: bool,
    external_source_bar_count: usize,
    derived_decision_bar_count: usize,
    first_external_available_time: String,
    last_external_available_time: String,
    first_decision_available_time: String,
    last_decision_available_time: String,
    empty_bar_policy: String,
    partial_first_bar_policy: String,
    partial_final_bar_policy: String,
    mapping_count: usize,
    terminal_decision_count: usize,
    mappings: Vec<BarTimeAuditMapping>,
    terminal_decisions: Vec<BarTimeTerminalDecisionAudit>,
}

#[derive(Debug, Clone, Serialize)]
struct BarTimeAuditMapping {
    symbol: String,
    decision_index: usize,
    decision_id: String,
    decision_stream_id: String,
    decision_bar_open_time: String,
    decision_event_time: String,
    decision_available_time: String,
    source_count: usize,
    source_first_external_execution_sequence: u64,
    decision_source_sequence: u64,
    execution_stream_id: String,
    execution_index: usize,
    execution_bar_open_time: String,
    execution_bar_close_time: String,
    execution_available_time: String,
    external_execution_sequence: u64,
    execution_open_price: f64,
    lifecycle_stage: &'static str,
    ordering_key: String,
    lifecycle: Vec<BarTimeLifecycleAuditRow>,
    signal_action: Option<String>,
    action_id: Option<String>,
    action_status: Option<String>,
    action_reason: Option<String>,
    eligible_fill_id: Option<String>,
    aggregation_lineage: Vec<BarTimeAggregationLineage>,
}

#[derive(Debug, Clone, Serialize)]
struct BarTimeLifecycleAuditRow {
    lifecycle_stage: &'static str,
    lifecycle_rank: u8,
    available_time: String,
    event_time: String,
    external_execution_sequence: u64,
    stream_id: String,
    source_sequence: u64,
    ordering_key: String,
}

#[derive(Debug, Clone, Serialize)]
struct BarTimeAggregationLineage {
    stream_id: String,
    parent_stream_id: String,
    parent_bar_count: usize,
    external_source_bar_count: usize,
    source_first_external_execution_sequence: u64,
    source_last_external_execution_sequence: u64,
    partial: bool,
}

#[derive(Debug, Clone, Serialize)]
struct BarTimeTerminalDecisionAudit {
    symbol: String,
    decision_index: usize,
    decision_id: String,
    decision_stream_id: String,
    decision_bar_open_time: String,
    decision_event_time: String,
    decision_available_time: String,
    source_count: usize,
    source_first_external_execution_sequence: u64,
    decision_source_sequence: u64,
    aggregation_lineage: Vec<BarTimeAggregationLineage>,
    signal_action: Option<String>,
    status: String,
    reason: Option<String>,
    action_id: Option<String>,
    eligible_fill_id: Option<String>,
    execution_index: Option<usize>,
}

#[derive(Debug, Error)]
pub enum EngineRuntimeError {
    #[error("runtime resource budget or storage failure: {0}")]
    Resource(String),
    #[error("invalid EngineRequest: {0}")]
    InvalidRequest(String),
    #[error("invalid MarketDataBundle: {0}")]
    InvalidBundle(String),
    #[error("unsupported EngineRequest profile: {0}")]
    UnsupportedProfile(String),
    #[error("{0}")]
    InvalidFuturesSessionCutoff(String),
    #[error("invalid fixed-allocation strategy: {0}")]
    InvalidAllocation(String),
    #[error("failed to read market data: {0}")]
    MarketData(String),
    #[error("accounting failed: {0}")]
    Accounting(String),
    #[error("sealed execution identity mismatch: {0}")]
    SealedExecutionIdentityMismatch(String),
    #[error("pre-session dependency proof invalid: {0}")]
    PreSessionDependencyProofInvalid(String),
    #[error("negative target is forbidden when shorting is disabled: {0}")]
    NegativeTargetShortForbidden(String),
    #[error("batch execution canceled")]
    Canceled,
    #[error("invalid EngineRequest: invalid engine request: {0}")]
    ReferenceMaxAgeDuration(crate::config::ReferenceMaxAgeDurationError),
    #[error("projection empty required overlap: {0}")]
    ProjectionEmptyRequiredOverlap(String),
    #[error("projection required internal gap: {0}")]
    ProjectionRequiredInternalGap(String),
    #[error("projection effective window required: {0}")]
    ProjectionEffectiveWindowRequired(String),
}

impl EngineRuntimeError {
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::Resource(_) => "runtime_resource_error",
            Self::InvalidFuturesSessionCutoff(_) => crate::expiring_futures::SESSION_CUTOFF_CODE,
            Self::InvalidBundle(message) | Self::MarketData(message)
                if message.contains("resource_error")
                    || message.contains("disk index failed")
                    || message.contains("runtime source spill") =>
            {
                "runtime_resource_error"
            }
            Self::ReferenceMaxAgeDuration(error) => error.error_code(),
            Self::SealedExecutionIdentityMismatch(_) => "sealed_execution_identity_mismatch",
            Self::PreSessionDependencyProofInvalid(_) => "pre_session_dependency_proof_invalid",
            Self::NegativeTargetShortForbidden(_) => "negative_target_short_forbidden",
            Self::Canceled => "canceled",
            Self::ProjectionEmptyRequiredOverlap(_) => "projection_empty_required_overlap",
            Self::ProjectionRequiredInternalGap(_) => "projection_required_internal_gap",
            Self::ProjectionEffectiveWindowRequired(_) => "projection_effective_window_required",
            Self::Accounting(message)
                if message.contains("negative target weight for ")
                    && message.contains("not allowed in long-only timeline accounting") =>
            {
                "negative_target_short_forbidden"
            }
            _ => "operation_failed",
        }
    }
}

fn runtime_request_error(error: crate::config::ConfigError) -> EngineRuntimeError {
    match error {
        crate::config::ConfigError::PreSessionDependencyProofInvalid(message) => {
            EngineRuntimeError::PreSessionDependencyProofInvalid(message)
        }
        crate::config::ConfigError::NegativeTargetShortForbidden(message) => {
            EngineRuntimeError::NegativeTargetShortForbidden(message)
        }
        crate::config::ConfigError::ReferenceMaxAgeDuration(error) => {
            EngineRuntimeError::ReferenceMaxAgeDuration(error)
        }
        crate::config::ConfigError::InvalidEngineRequest(message)
            if message.contains("request_hash") =>
        {
            EngineRuntimeError::SealedExecutionIdentityMismatch(message)
        }
        other => EngineRuntimeError::InvalidRequest(other.to_string()),
    }
}

impl PreparedRuntimeStreams {
    fn validate(&self) -> Result<(), EngineRuntimeError> {
        if self.execution_stream_id.trim().is_empty() || self.decision_stream_id.trim().is_empty() {
            return Err(EngineRuntimeError::InvalidRequest(
                "prepared runtime stream IDs must not be empty".to_string(),
            ));
        }
        if self.execution_bars_by_symbol.is_empty()
            || self.execution_bars_by_symbol.len() != self.decision_bars_by_symbol.len()
        {
            return Err(EngineRuntimeError::MarketData(
                "prepared runtime streams must cover the same non-empty symbol set".to_string(),
            ));
        }
        for (symbol, execution_bars) in &self.execution_bars_by_symbol {
            let decisions = self.decision_bars_by_symbol.get(symbol).ok_or_else(|| {
                EngineRuntimeError::MarketData(format!(
                    "prepared decision stream is missing symbol {symbol}"
                ))
            })?;
            if execution_bars.is_empty() || decisions.is_empty() {
                return Err(EngineRuntimeError::MarketData(format!(
                    "prepared runtime stream for {symbol} must not be empty"
                )));
            }
            for decision in decisions {
                validate_prepared_decision(
                    symbol,
                    execution_bars,
                    &self.decision_stream_id,
                    decision,
                )?;
            }
        }
        if !self.aggregated && self.execution_stream_id != self.decision_stream_id {
            return Err(EngineRuntimeError::InvalidRequest(
                "non-aggregated prepared streams require decision=execution".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone)]
struct CanonicalWorkflowWindow {
    history_start: String,
    start: String,
    end: String,
}

#[cfg(test)]
fn execute_engine_request(input: EngineRequestExecutionInput) -> Result<Value, EngineRuntimeError> {
    input
        .market_data_bundle
        .validate()
        .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?;
    let mut market_data_bundle = RuntimeMarketDataBundle::from_v2(&input.market_data_bundle);
    apply_workflow_history_window(&input.engine_request, &mut market_data_bundle)?;
    execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: input.engine_request,
        market_data_bundle,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
    })
}

pub fn execute_engine_request_v3(
    input: EngineRequestExecutionV3Input,
) -> Result<Value, EngineRuntimeError> {
    execute_engine_request_v3_with_callbacks(input, &|| false, &|_| {})
}

pub fn execute_engine_request_v3_with_callbacks(
    input: EngineRequestExecutionV3Input,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    execute_engine_request_v3_retained_with_callbacks(
        input,
        ResultMaterializationV1::Full,
        canceled,
        progress,
    )
}

struct CashBatchPreparedSource {
    base: RuntimeMarketDataBundle,
    evidence: cash_runtime_v230::SharedSingleCashEvidence,
    fingerprint: Vec<(String, String)>,
}

pub fn execute_engine_request_v3_retained_with_callbacks(
    input: EngineRequestExecutionV3Input,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    if crate::perpetual_portfolio::requested(&input.engine_request) {
        if materialization != ResultMaterializationV1::Full {
            return Err(EngineRuntimeError::UnsupportedProfile("wallet portfolio requires its full journal".into()));
        }
        return run_multivenue_perpetual(input,canceled);
    }
    if crate::expiring_futures::requested(&input.engine_request) {
        if materialization != ResultMaterializationV1::Full {
            return Err(EngineRuntimeError::UnsupportedProfile("expiring futures require full exact journal".into()));
        }
        return run_expiring_futures(input, canceled);
    }
    execute_engine_request_v3_with_batch_source(input, materialization, canceled, progress, None)
}

fn run_multivenue_perpetual(
    input: EngineRequestExecutionV3Input,
    canceled: &dyn Fn() -> bool,
) -> Result<Value,EngineRuntimeError> {
    use crate::perpetual_portfolio as portfolio;
    input.engine_request.validate_v3_preparation().map_err(runtime_request_error)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    let plan=portfolio::request_plan(&input.engine_request)
        .map_err(|e|EngineRuntimeError::InvalidRequest(e.to_string()))?
        .ok_or_else(||EngineRuntimeError::InvalidRequest("missing wallet portfolio plan".into()))?;
    let evidence=portfolio::evidence(&plan,&input.market_data_bundle)
        .map_err(|e|EngineRuntimeError::InvalidBundle(e.to_string()))?;
    crate::market_data_kernel::replay_market_data_bundle_v3_with_cancellation(
        crate::market_data_kernel::MarketDataBundleV3ReplayInput{manifest:input.market_data_bundle.clone(),
            bundle_root:input.market_data_bundle_root,batch_rows:crate::market_data_kernel::MAX_BATCH_ROWS},canceled,
    ).map_err(|e|if canceled(){EngineRuntimeError::Canceled}else{EngineRuntimeError::InvalidBundle(e)})?;
    let context=format!("multivenue_perpetual.v1:{}:{}",portfolio::exact_digest(&plan)
        .map_err(|e|EngineRuntimeError::InvalidRequest(e.to_string()))?,input.market_data_bundle.seal.content_hash);
    let io_error=|e:std::io::Error|EngineRuntimeError::Accounting(format!("wallet portfolio artifact: {e}"));
    let target=input.artifact_output_dir.as_deref().map(std::path::Path::new)
        .map(std::path::Path::canonicalize).transpose().map_err(io_error)?;
    let temp=match &target {Some(dir)=>tempfile::tempdir_in(dir),None=>tempfile::tempdir()}.map_err(io_error)?;
    let staged=temp.path().join("journal.sqlite");
    let mut response=portfolio::execute(&plan,evidence,context.as_bytes(),&staged,canceled)
        .map_err(|e|if canceled(){EngineRuntimeError::Canceled}else{EngineRuntimeError::Accounting(e.to_string())})?;
    response["schema_version"]=serde_json::json!("multivenue_perpetual_result.v1");
    response["source_content_hash"]=serde_json::json!(input.market_data_bundle.seal.content_hash);
    response["request_hash"]=serde_json::json!(input.engine_request.request_hash);
    if let Some(dir)=target {
        if canceled(){return Err(EngineRuntimeError::Canceled);}
        let id=portfolio::exact_digest(&context).map_err(|e|EngineRuntimeError::Accounting(e.to_string()))?;
        let path=dir.join(format!("wallets-{id}.sqlite"));
        std::fs::hard_link(&staged,&path).map_err(io_error)?;
        response["journal_path"]=serde_json::json!(path);
    }
    Ok(response)
}

fn run_expiring_futures(
    input: EngineRequestExecutionV3Input,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, EngineRuntimeError> {
    use crate::expiring_futures as lifecycle;
    input.engine_request.validate_v3_preparation().map_err(runtime_request_error)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    let plan = lifecycle::request_plan(&input.engine_request)
        .map_err(|e| EngineRuntimeError::InvalidRequest(e.into()))?
        .ok_or_else(|| EngineRuntimeError::InvalidRequest("missing futures plan".into()))?;
    let bound = lifecycle::replay_sealed(
        &plan, &input.market_data_bundle, &input.market_data_bundle_root, canceled,
    ).map_err(|error| {
        if canceled() {
            EngineRuntimeError::Canceled
        } else if error.code() == lifecycle::SESSION_CUTOFF_CODE {
            EngineRuntimeError::InvalidFuturesSessionCutoff(error.to_string())
        } else {
            EngineRuntimeError::InvalidBundle(error.to_string())
        }
    })?;
    let context = format!("expiring_futures.v1:{}:{}", lifecycle::exact_digest(&plan).map_err(|e| EngineRuntimeError::InvalidRequest(e.into()))?,
        input.market_data_bundle.seal.content_hash);
    let io_error = |e: std::io::Error| EngineRuntimeError::Accounting(format!("futures artifact: {e}"));
    let output = input.artifact_output_dir.as_deref().map(std::path::Path::new)
        .map(std::path::Path::canonicalize).transpose().map_err(io_error)?;
    let temp = match &output {
        Some(dir) => tempfile::tempdir_in(dir),
        None => tempfile::tempdir(),
    }.map_err(io_error)?;
    let staged = temp.path().join("journal.sqlite");
    let (head, result) = lifecycle::execute(bound,context.as_bytes(),&staged,canceled)
        .map_err(|e| if canceled() { EngineRuntimeError::Canceled } else { EngineRuntimeError::Accounting(e.into()) })?;
    let mut response = serde_json::json!({
        "schema_version":"expiring_futures_execution_result.v1",
        "terminal":result,"journal_head":head,"source_content_hash":input.market_data_bundle.seal.content_hash,
        "request_hash":input.engine_request.request_hash,"result_validation":{"status":"valid","checks":["economic_replay","exact_postings","wallet_balance"]},
    });
    if let Some(dir) = output {
        if canceled() { return Err(EngineRuntimeError::Canceled); }
        let digest = lifecycle::exact_digest(&context).map_err(|e| EngineRuntimeError::Accounting(e.into()))?;
        let dest = dir.join(format!("futures-{digest}.sqlite"));
        std::fs::hard_link(&staged,&dest).map_err(io_error)?;
        response["journal_path"] = serde_json::json!(dest);
    }
    Ok(response)
}

fn execute_engine_request_v3_with_batch_source(
    input: EngineRequestExecutionV3Input,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    mut prepared: Option<&mut Option<std::sync::Arc<CashBatchPreparedSource>>>,
) -> Result<Value, EngineRuntimeError> {
    if materialization == ResultMaterializationV1::SummaryOnly
        && (input
            .engine_request
            .simulation
            .cash_quantity_capability
            .is_none()
            || input
                .engine_request
                .simulation
                .perpetual_execution_spec
                .is_some())
    {
        return Err(EngineRuntimeError::UnsupportedProfile("single Summary requires the supported cash capability; perpetual Summary is batch transport".into()));
    }
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    if input
        .engine_request
        .simulation
        .perpetual_execution_spec
        .is_some()
    {
        input
            .engine_request
            .validate_v3_preparation()
            .map_err(runtime_request_error)?;
        validate_sealed_execution_identity_request(&input.engine_request)?;
        let mut result = crate::perpetual_result_artifacts::execute_normal_with_observer(
            &input.engine_request,
            &input.market_data_bundle,
            &input.market_data_bundle_root,
            input.artifact_output_dir.as_deref(),
            input.artifact_run_id.as_deref(),
            canceled,
            &|rows| {
                progress(
                    serde_json::json!({"stage":"backtester","phase":"result_artifact_validation",
                "artifact_rows_processed":rows,"candidate_completed":0,"candidate_total":1,
                "last_heartbeat_at":chrono::Utc::now().to_rfc3339()}),
                )
            },
            Some(progress),
        )?;
        attach_execution_identities(
            &mut result,
            std::slice::from_ref(&input.engine_request),
            &input.market_data_bundle.seal.content_hash,
            false,
        )?;
        return Ok(result);
    }
    if input
        .engine_request
        .simulation
        .cash_quantity_capability
        .is_none()
    {
        ensure_cash_quantity_runtime_supported(std::slice::from_ref(&input.engine_request))?;
    }
    progress(serde_json::json!({"stage":"backtester", "phase":"source_preparation_work",
        "operation_phase":"single_source_prepare", "operation":"request_validation", "state":"started",
        "candidate_completed":0, "candidate_total":1}));
    input
        .engine_request
        .validate_v3_preparation()
        .map_err(runtime_request_error)?;
    let _seed_context = evaluation_seed_context(&input.engine_request)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    progress(serde_json::json!({"stage":"backtester", "phase":"source_preparation_work",
        "operation_phase":"single_source_prepare", "operation":"request_validation", "state":"completed",
        "candidate_completed":0, "candidate_total":1}));
    if input
        .engine_request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .and_then(|capability| capability.get("schema_version"))
        .and_then(Value::as_str)
        == Some("cash_quantity_execution.v2")
        && input
            .market_data_bundle
            .tables
            .cash_open_quote_evidence
            .is_none()
    {
        return Err(EngineRuntimeError::InvalidBundle(
            "cash_quantity_execution.v2 requires sealed cash_open_quote_evidence".to_string(),
        ));
    }
    let identity_request = input.engine_request.clone();
    let sealed_content_hash = input.market_data_bundle.seal.content_hash.clone();
    let mut operation_counts = RuntimeMarketDataOperationCounts::default();
    let source_progress = |table: &str, rows: usize| progress(serde_json::json!({
        "stage": "backtester", "phase": "source_replay",
        "operation_phase": "single_source_prepare", "table_id": table,
        "rows_processed": rows, "candidate_completed": 0, "candidate_total": 1,
    }));
    let source_phase = |operation: &str, state: &str| progress(serde_json::json!({
        "stage": "backtester", "phase": "source_preparation_work",
        "operation_phase": "single_source_prepare", "operation": operation,
        "state": state, "candidate_completed": 0, "candidate_total": 1,
    }));
    let replay_needed = !matches!(prepared.as_deref(), Some(Some(_)));
    if replay_needed {
        source_phase("sealed_source_replay", "started");
    }
    let fingerprint = if let Some(Some(shared)) = prepared.as_deref() {
        source_phase("cash_batch_source_hash", "started");
        crate::market_data_kernel::verify_cash_batch_source_fingerprint(
            &input.market_data_bundle, &input.market_data_bundle_root, canceled, &shared.fingerprint,
        ).map_err(|e| if canceled() { EngineRuntimeError::Canceled } else { EngineRuntimeError::InvalidBundle(e) })?;
        source_phase("cash_batch_source_hash", "completed");
        None
    } else if prepared.is_some() {
        source_phase("cash_batch_source_hash", "started");
        let value = crate::market_data_kernel::cash_batch_source_fingerprint(
            &input.market_data_bundle, &input.market_data_bundle_root, canceled,
        ).map_err(|e| if canceled() { EngineRuntimeError::Canceled } else { EngineRuntimeError::InvalidBundle(e) })?;
        source_phase("cash_batch_source_hash", "completed");
        Some(value)
    } else { None };
    let mut captured = input.engine_request.simulation.cash_quantity_capability.as_ref()
        .filter(|cap| cap["schema_version"] == "cash_quantity_execution.v5"
            || (cap["schema_version"] == "cash_quantity_execution.v3"
                && input.engine_request.data_requirements.symbols.len() == 1
                && crate::runtime_route::is_single_asset_signal_request(&input.engine_request))
            || (prepared.is_some() && cap["schema_version"] == "cash_quantity_execution.v4"
                && classify_runtime_route(&input.engine_request).is_ok_and(|route| route == RuntimeRoute::CalendarSameSession)))
        .map(|_| cash_runtime_v230::portfolio::PortfolioEvidenceSnapshot::new(&input.market_data_bundle, &input.engine_request.data_requirements.symbols, canceled));
    let control = crate::runtime_market_data_view::RuntimeReplayControl {
        canceled, progress: &source_progress, phase_progress: &source_phase,
    };
    let base_result = if let Some(Some(shared)) = prepared.as_deref() {
        source_phase("cash_batch_source_reuse", "started");
        RuntimeMarketDataBundle::validate_cash_batch_source_request(&input.engine_request, &input.market_data_bundle)
            .map_err(EngineRuntimeError::InvalidBundle)?;
        source_phase("cash_batch_source_reuse", "completed");
        Ok(shared.base.clone())
    } else if let Some(snapshot) = captured.as_mut() {
        RuntimeMarketDataBundle::from_v3_base_with_fanout(
            &input.engine_request, &input.market_data_bundle, &input.market_data_bundle_root,
            &mut operation_counts, control, snapshot,
        )
    } else {
        RuntimeMarketDataBundle::from_v3_base_with_control(
            &input.engine_request, &input.market_data_bundle, &input.market_data_bundle_root,
            &mut operation_counts, control,
        )
    };
    let base_bundle = base_result.map_err(|message| if canceled() && message.contains("runtime_source_preparation_canceled") {
        EngineRuntimeError::Canceled
    } else {
        EngineRuntimeError::SealedExecutionIdentityMismatch(message)
    })?;
    if let Some(slot) = prepared.as_deref_mut() {
        if slot.is_none() {
            source_phase("cash_batch_source_hash", "started");
            let after = crate::market_data_kernel::cash_batch_source_fingerprint(
                &input.market_data_bundle, &input.market_data_bundle_root, canceled,
            ).map_err(|e| if canceled() { EngineRuntimeError::Canceled } else { EngineRuntimeError::InvalidBundle(e) })?;
            source_phase("cash_batch_source_hash", "completed");
            if Some(&after) != fingerprint.as_ref() {
                return Err(EngineRuntimeError::InvalidBundle("cash batch source bytes changed during replay".into()));
            }
            let evidence = cash_runtime_v230::SharedSingleCashEvidence::from_snapshot(
                captured.take().ok_or_else(|| EngineRuntimeError::InvalidBundle("cash batch evidence missing".into()))?,
                &sealed_content_hash, &input.engine_request.data_requirements.symbols[0],
            )?;
            *slot = Some(std::sync::Arc::new(CashBatchPreparedSource { base: base_bundle.clone(), evidence, fingerprint: after }));
        }
    }
    if replay_needed {
        source_phase("sealed_source_replay", "completed");
    }
    let admission = if projection_admission_required(&input.engine_request) {
        Some(
            derive_single_projection_admission(
                &input.engine_request,
                &base_bundle,
                &input.market_data_bundle,
            )
            .map_err(|error| match error {
                ProjectionAdmissionError::EmptyRequiredOverlap(message) => {
                    EngineRuntimeError::ProjectionEmptyRequiredOverlap(message)
                }
                ProjectionAdmissionError::RequiredInternalGap(message) => {
                    EngineRuntimeError::ProjectionRequiredInternalGap(message)
                }
                ProjectionAdmissionError::EffectiveWindowRequired(message) => {
                    EngineRuntimeError::ProjectionEffectiveWindowRequired(message)
                }
                ProjectionAdmissionError::Unsupported(message) => {
                    EngineRuntimeError::UnsupportedProfile(message)
                }
            })?,
        )
    } else {
        None
    };
    let effective_context = admission
        .as_ref()
        .map(|admission| {
            derive_effective_scoring_context(&input.engine_request, admission)
                .map_err(EngineRuntimeError::UnsupportedProfile)
        })
        .transpose()?
        .flatten();
    let mut base_bundle = base_bundle;
    base_bundle.effective_scoring_context = effective_context.clone();
    let seed_context = evaluation_seed_context_for_effective_context(
        &input.engine_request,
        effective_context.as_ref(),
    )?;
    source_phase("source_field_materialization", "started");
    let mut runtime_bundle = base_bundle
        .materialize_source_domain_fields_with_counts(
            &input.engine_request,
            seed_context.as_ref(),
            &mut operation_counts,
        )
        .map_err(EngineRuntimeError::InvalidBundle)?;
    source_phase("source_field_materialization", "completed");
    source_phase("pre_session_proof", "started");
    runtime_bundle
        .issue_sealed_pre_session_proof(&input.engine_request)
        .map_err(EngineRuntimeError::InvalidBundle)?;
    source_phase("pre_session_proof", "completed");
    runtime_bundle.effective_scoring_context = effective_context.clone();
    let outside_window_next = outside_window_next_bar(&input.engine_request, &runtime_bundle)?;
    apply_workflow_history_window(&input.engine_request, &mut runtime_bundle)?;
    if input.engine_request.strategy.decision_plan.rebalance.get("event_window").is_none() {
        runtime_bundle.release_reference_source_frames();
    }
    drop(base_bundle);
    if input
        .engine_request
        .simulation
        .cash_quantity_capability
        .is_some()
    {
        let mut result = cash_runtime_v230::execute_retained_with_callbacks(
            &input.engine_request,
            &runtime_bundle,
            &input.market_data_bundle,
            &input.market_data_bundle_root,
            input.artifact_output_dir.as_deref(),
            input.artifact_run_id.as_deref(),
            materialization,
            canceled,
            progress,
            captured,
            outside_window_next.as_ref(),
            prepared.as_deref().and_then(|slot| slot.as_ref()).map(|value| &value.evidence),
        )?;
        attach_execution_identities(
            &mut result,
            std::slice::from_ref(&identity_request),
            &sealed_content_hash,
            false,
        )?;
        attach_projection_admission_diagnostics(
            &mut result,
            std::slice::from_ref(&identity_request),
            std::slice::from_ref(&admission),
            false,
        )
        .map_err(EngineRuntimeError::Accounting)?;
        attach_single_effective_scoring_context(&mut result, effective_context.as_ref())
            .map_err(EngineRuntimeError::Accounting)?;
        return Ok(result);
    }
    let mut result = execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
        engine_request: input.engine_request,
        market_data_bundle: runtime_bundle,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
    })?;
    attach_execution_identities(
        &mut result,
        std::slice::from_ref(&identity_request),
        &sealed_content_hash,
        false,
    )?;
    attach_projection_admission_diagnostics(
        &mut result,
        std::slice::from_ref(&identity_request),
        std::slice::from_ref(&admission),
        false,
    )
    .map_err(EngineRuntimeError::Accounting)?;
    attach_single_effective_scoring_context(&mut result, effective_context.as_ref())
        .map_err(EngineRuntimeError::Accounting)?;
    Ok(result)
}

fn execute_runtime_engine_request(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    if input
        .engine_request
        .simulation
        .perpetual_execution_spec
        .is_some()
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "perpetual_canonical_result_adapter_pending".into(),
        ));
    }
    if crate::engine_request::v3_deferred_reference_dependency_fields(&input.engine_request)
        .is_empty()
    {
        input
            .engine_request
            .validate()
            .map_err(runtime_request_error)?;
    } else {
        input
            .market_data_bundle
            .verify_sealed_pre_session_proof(&input.engine_request)
            .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
    }
    if input.engine_request.data_requirements.symbols != input.market_data_bundle.symbols {
        return Err(EngineRuntimeError::InvalidBundle(
            "bundle symbols do not match EngineRequest".to_string(),
        ));
    }
    let prepared_runtime_streams =
        prepare_runtime_streams(&input.engine_request, &input.market_data_bundle)?;
    validate_prepared_profile_binding(&input.engine_request, &prepared_runtime_streams)?;

    match classify_runtime_route(&input.engine_request)? {
        RuntimeRoute::PositionDecisionSameSession => execute_position_decision_same_session(input),
        RuntimeRoute::PositionDecisionNextOpen => execute_position_decision_next_open(input),
        RuntimeRoute::ResetTimer => execute_reset_timer(input),
        RuntimeRoute::CalendarSameSession => execute_calendar_same_session(input),
        RuntimeRoute::CalendarOverlay => execute_calendar_overlay(input),
        RuntimeRoute::SingleAssetSignal => {
            execute_single_asset_signal(input, &prepared_runtime_streams)
        }
        RuntimeRoute::FixedAllocation => execute_fixed_allocation(input),
        RuntimeRoute::DailyRank => execute_daily_rank(input),
        RuntimeRoute::ExpiringFutures | RuntimeRoute::MultivenuePerpetual => Err(EngineRuntimeError::UnsupportedProfile(
            "expiring futures require sealed v3 admission and single execution".into(),
        )),
    }
}

#[cfg(test)]
fn execute_engine_request_batch(
    input: EngineRequestBatchExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    input
        .market_data_bundle
        .validate()
        .map_err(|error| EngineRuntimeError::InvalidBundle(error.to_string()))?;
    let mut market_data_bundle = RuntimeMarketDataBundle::from_v2(&input.market_data_bundle);
    let first_request = input.engine_requests.first().ok_or_else(|| {
        EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
    })?;
    apply_workflow_history_window(first_request, &mut market_data_bundle)?;
    execute_runtime_engine_request_batch(RuntimeEngineRequestBatchExecutionInput {
        engine_requests: input.engine_requests,
        market_data_bundle,
        source_domain: None,
        artifact_output_dir: input.artifact_output_dir,
        artifact_run_id: input.artifact_run_id,
        result_materialization: ResultMaterializationV1::Full,
    })
}

pub fn execute_engine_request_batch_v3(
    input: EngineRequestBatchExecutionV3Input,
) -> Result<Value, EngineRuntimeError> {
    fn never_cancel() -> bool {
        false
    }
    fn ignore_progress(_: Value) {}
    let request_id = input
        .engine_requests
        .first()
        .map(|request| request.request_id.clone())
        .unwrap_or_else(|| "legacy-batch".to_string());
    execute_engine_request_batch_v3_with_callbacks(
        input,
        &request_id,
        &never_cancel,
        &ignore_progress,
    )
}

pub fn execute_engine_request_batch_v3_with_callbacks(
    input: EngineRequestBatchExecutionV3Input,
    request_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    let batch_started = Instant::now();
    if input.engine_requests.is_empty() {
        return Err(EngineRuntimeError::InvalidRequest(
            "engine_requests must not be empty".to_string(),
        ));
    }
    if input
        .engine_requests
        .iter()
        .any(|request| request.simulation.perpetual_execution_spec.is_some())
    {
        return perpetual_batch::execute(input, request_id, canceled, progress);
    }
    if input.engine_requests.iter().all(|r|r.simulation.cash_quantity_capability.is_some()) {
        return batch_plans::execute_cash_quantity_batch(input,request_id,canceled,progress);
    }
    if input.candidate_artifact_run_ids.is_some() {return Err(EngineRuntimeError::InvalidRequest("cash candidate storage IDs require a cash batch".into()));}
    ensure_cash_quantity_runtime_supported(&input.engine_requests)?;
    let expected_window = input.engine_requests[0].workflow.window.clone();
    let source_seed_window_batch = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some()
            && request
                .strategy
                .decision_plan
                .computed_fields
                .iter()
                .any(|field| field.get("evaluation_domain").is_some())
    });
    let compatible_score_windows = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some()
            && match (&expected_window, &request.workflow.window) {
                (Some(expected), Some(window)) => {
                    expected.start == window.start && expected.end == window.end
                }
                _ => false,
            }
    });
    let identity_requests = input.engine_requests.clone();
    let sealed_content_hash = input.market_data_bundle.seal.content_hash.clone();
    for request in &input.engine_requests {
        request
            .validate_v3_preparation()
            .map_err(runtime_request_error)?;
        let _seed_context = evaluation_seed_context(request)?;
        validate_sealed_execution_identity_request(request)?;
        if request.workflow.window != expected_window
            && !source_seed_window_batch
            && !compatible_score_windows
        {
            return Err(EngineRuntimeError::InvalidRequest(
                "EngineRequest batch requires one exact workflow.window".to_string(),
            ));
        }
        validate_v3_reference_identity_binding(request, &input.market_data_bundle)
            .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
        if request.data_requirements.symbols != input.market_data_bundle.execution_stream.symbols {
            return Err(EngineRuntimeError::InvalidBundle(
                "bundle symbols do not match EngineRequest batch".to_string(),
            ));
        }
    }
    let first_request = &input.engine_requests[0];
    let mut operation_counts = RuntimeMarketDataOperationCounts::default();
    let bundle_replay_started = Instant::now();
    let source_progress = |table: &str, rows: usize| {
        progress(serde_json::json!({
            "request_id":request_id,"stage":"backtester","phase":"source_replay",
            "table_id":table,"rows_processed":rows,"candidate_completed":0,
            "candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let source_phase_progress = |operation: &str, state: &str| {
        progress(serde_json::json!({
            "request_id":request_id, "stage":"backtester", "phase":"source_preparation_work",
            "operation":operation, "state":state,
            "candidate_completed":0, "candidate_total":input.engine_requests.len(),
            "rows_processed":0, "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let base_bundle = RuntimeMarketDataBundle::from_v3_base_with_control(
        first_request,
        &input.market_data_bundle,
        &input.market_data_bundle_root,
        &mut operation_counts,
        RuntimeReplayControl {
            canceled,
            progress: &source_progress,
            phase_progress: &source_phase_progress,
        },
    )
    .map_err(|error| {
        if canceled() {
            EngineRuntimeError::Canceled
        } else {
            EngineRuntimeError::SealedExecutionIdentityMismatch(error)
        }
    })?;
    progress(
        serde_json::json!({"request_id":request_id,"stage":"backtester",
            "phase":"source_preparation_complete","source_rows":base_bundle.row_count,
            "candidate_completed":0,"candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }),
    );
    if canceled() {
        return Err(EngineRuntimeError::Canceled);
    }
    let prepared_progress = |phase: &str, completed: usize| {
        progress(serde_json::json!({
            "request_id":request_id,"stage":"backtester","phase":phase,
            "candidate_prepared":completed,"candidate_completed":0,
            "candidate_total":input.engine_requests.len(),
            "elapsed_ms":batch_started.elapsed().as_millis() as u64,
            "last_heartbeat_at":chrono::Utc::now().to_rfc3339(),
        }))
    };
    let source_domain_started = Instant::now();
    for (index, request) in input.engine_requests.iter().enumerate() {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        validate_bundle_request_binding(request, &base_bundle)?;
        prepared_progress("source_candidate_binding", index + 1);
    }
    let projection_required = input
        .engine_requests
        .iter()
        .map(projection_admission_required)
        .collect::<Vec<_>>();
    let any_projection_required = projection_required.iter().any(|required| *required);
    let all_projection_required = projection_required.iter().all(|required| *required);
    let all_explicit_evaluation_context = input.engine_requests.iter().all(|request| {
        request.data_requirements.evaluation_policy.is_some() && request.workflow.window.is_some()
    });
    if any_projection_required && !all_projection_required {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "batch projection admission requires every candidate to use the sealed as-of route"
                .to_string(),
        ));
    }
    let mut admissions = vec![None; input.engine_requests.len()];
    let mut effective_contexts = vec![None; input.engine_requests.len()];
    if input.engine_requests.len() > 1 && all_projection_required && all_explicit_evaluation_context
    {
        let reference_ids = input
            .market_data_bundle
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect::<BTreeSet<_>>();
        let mut facts_and_roles = Vec::with_capacity(input.engine_requests.len());
        let mut requested_labels_by_candidate = Vec::with_capacity(input.engine_requests.len());
        for request in &input.engine_requests {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            if request.data_requirements.evaluation_policy.is_none()
                || request.workflow.window.is_none()
            {
                return Err(EngineRuntimeError::ProjectionEffectiveWindowRequired(
                    "projection_effective_window_required: compatible batch requires explicit evaluation_policy and workflow.window"
                        .to_string(),
                ));
            }
            let facts = base_bundle
                .build_coverage_facts(&request.request_hash, &input.market_data_bundle)
                .map_err(EngineRuntimeError::UnsupportedProfile)?;
            let roles = analyze_strategy_input_roles(
                request,
                &reference_ids,
                &input.market_data_bundle.bundle_id,
                &input.market_data_bundle.seal.content_hash,
            )
            .map_err(EngineRuntimeError::UnsupportedProfile)?;
            let labels =
                requested_projection_labels_for_request(request, &facts.execution_decision_grid)
                    .map_err(EngineRuntimeError::UnsupportedProfile)?;
            if let Some(expected) = requested_labels_by_candidate.first() {
                if &labels != expected {
                    return Err(EngineRuntimeError::InvalidRequest(
                        "EngineRequest batch requires identical requested inclusive score labels"
                            .to_string(),
                    ));
                }
            }
            requested_labels_by_candidate.push(labels);
            facts_and_roles.push((facts, roles));
            prepared_progress("source_projection_facts", facts_and_roles.len());
        }
        let requested_labels = requested_labels_by_candidate
            .first()
            .cloned()
            .ok_or_else(|| {
                EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
            })?;
        let candidate_refs = facts_and_roles
            .iter()
            .map(|(facts, roles)| (facts, roles))
            .collect::<Vec<_>>();
        let common_plan =
            plan_projection_interval_batch_union_for_labels(&candidate_refs, requested_labels)
                .map_err(EngineRuntimeError::UnsupportedProfile)?;
        if common_plan.strict_coverage_status == "empty_required_overlap" {
            return Err(EngineRuntimeError::ProjectionEmptyRequiredOverlap(
                "batch projection has empty required overlap".to_string(),
            ));
        }
        if let Some(gap) = common_plan.internal_projection_gaps.first() {
            return Err(EngineRuntimeError::ProjectionRequiredInternalGap(format!(
                "projection_required_internal_gap: {}:{}:{}",
                gap.stream_id,
                gap.session_label,
                gap.reason.as_deref().unwrap_or("unspecified")
            )));
        }
        for (index, ((facts, roles), request)) in facts_and_roles
            .iter()
            .zip(input.engine_requests.iter())
            .enumerate()
        {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            let local_plan = plan_projection_interval_for_labels(
                facts,
                roles,
                requested_labels_by_candidate[index].clone(),
            )
            .map_err(EngineRuntimeError::UnsupportedProfile)?;
            if local_plan.strict_coverage_status == "empty_required_overlap" {
                return Err(EngineRuntimeError::ProjectionEmptyRequiredOverlap(format!(
                    "candidate {} has empty required overlap",
                    index
                )));
            }
            if let Some(gap) = local_plan.internal_projection_gaps.first() {
                return Err(EngineRuntimeError::ProjectionRequiredInternalGap(format!(
                    "projection_required_internal_gap: candidate {} {}:{}:{}",
                    index,
                    gap.stream_id,
                    gap.session_label,
                    gap.reason.as_deref().unwrap_or("unspecified")
                )));
            }
            admissions[index] = Some(admission_from_projection_plan(local_plan.clone()));
            effective_contexts[index] =
                derive_batch_effective_scoring_context(request, &local_plan, &common_plan)
                    .map_err(EngineRuntimeError::UnsupportedProfile)?;
            prepared_progress("source_projection_admission", index + 1);
        }
    } else {
        for (index, request) in input.engine_requests.iter().enumerate() {
            if canceled() {
                return Err(EngineRuntimeError::Canceled);
            }
            if projection_admission_required(request) {
                admissions[index] = Some(
                    derive_projection_admission(request, &base_bundle, &input.market_data_bundle)
                        .map_err(|error| match error {
                        ProjectionAdmissionError::EmptyRequiredOverlap(message) => {
                            EngineRuntimeError::ProjectionEmptyRequiredOverlap(message)
                        }
                        ProjectionAdmissionError::RequiredInternalGap(message) => {
                            EngineRuntimeError::ProjectionRequiredInternalGap(message)
                        }
                        ProjectionAdmissionError::EffectiveWindowRequired(message) => {
                            EngineRuntimeError::ProjectionEffectiveWindowRequired(message)
                        }
                        ProjectionAdmissionError::Unsupported(message) => {
                            EngineRuntimeError::UnsupportedProfile(message)
                        }
                    })?,
                );
            }
            prepared_progress("source_projection_admission", index + 1);
        }
    }
    let mut plan_keys = Vec::with_capacity(input.engine_requests.len());
    let mut bundles = BTreeMap::new();
    for (index, request) in input.engine_requests.iter().enumerate() {
        if canceled() {
            return Err(EngineRuntimeError::Canceled);
        }
        let seed_context = evaluation_seed_context_for_effective_context(
            request,
            effective_contexts[index].as_ref(),
        )?;
        let plan_key = base_bundle
            .source_domain_plan_key_for_context(
                request,
                seed_context.as_ref(),
                effective_contexts[index].as_ref(),
            )
            .map_err(EngineRuntimeError::InvalidBundle)?;
        if !bundles.contains_key(&plan_key) {
            let mut candidate_base_bundle = base_bundle.clone();
            candidate_base_bundle.effective_scoring_context = effective_contexts[index].clone();
            let mut materialized = candidate_base_bundle
                .materialize_source_domain_fields_with_counts(
                    request,
                    seed_context.as_ref(),
                    &mut operation_counts,
                )
                .map_err(EngineRuntimeError::InvalidBundle)?;
            apply_workflow_history_window(request, &mut materialized)?;
            bundles.insert(plan_key.clone(), materialized);
        }
        let candidate_bundle = bundles.get_mut(&plan_key).ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(format!(
                "source-domain plan cache is missing mutable proof candidate {index}"
            ))
        })?;
        candidate_bundle
            .issue_sealed_pre_session_proof(request)
            .map_err(EngineRuntimeError::InvalidBundle)?;
        plan_keys.push(plan_key);
        prepared_progress("source_candidate_materialization", index + 1);
    }
    // Every plan and sealed proof is complete. Keep projected execution data
    // and coverage mappings, but stop retaining raw reference preparation data.
    for bundle in bundles.values_mut() {
        bundle.release_reference_source_frames();
    }
    drop(base_bundle);
    let runtime_bundle = bundles
        .get(plan_keys.first().ok_or_else(|| {
            EngineRuntimeError::InvalidRequest("engine_requests must not be empty".to_string())
        })?)
        .cloned()
        .ok_or_else(|| {
            EngineRuntimeError::InvalidBundle(
                "source-domain plan cache is missing the first candidate".to_string(),
            )
        })?;
    let source_domain_cache_evidence = serde_json::json!({
        "schema_version": "source_domain_plan_cache.v1",
        "bundle_replay_count": operation_counts.bundle_replay_count,
        "execution_table_read_count": operation_counts.execution_table_read_count,
        "session_table_read_count": operation_counts.session_table_read_count,
        "eligibility_table_read_count": operation_counts.eligibility_table_read_count,
        "reference_table_read_count": operation_counts.reference_table_read_count,
        "post_replay_file_open_count": operation_counts.post_replay_file_open_count,
        "unique_plan_count": bundles.len(),
        "materialization_count": operation_counts.source_domain_materialization_count,
        "feature_compute_count": operation_counts.source_domain_feature_compute_count,
        "candidate_plan_lookup_count": plan_keys.len(),
    });
    let candidate_total = input.engine_requests.len();
    let chunk_size = recommended_chunk_size(input.workload_plan.as_ref(), candidate_total)?;
    let row_count = runtime_bundle.row_count;
    let control = BatchExecutionControl {
        request_id,
        candidate_total,
        row_count,
        chunk_size,
        started: Instant::now(),
        canceled,
        progress,
        phase_timing_enabled: std::env::var_os("LO2CIN4BT_ENGINE_PHASE_TIMINGS").is_some(),
    };
    control.emit_phase_timing("bundle_replay", bundle_replay_started);
    control.emit_phase_timing("source_domain_materialization", source_domain_started);
    control.emit_phase_timing("request_validation_and_source_domain_setup", batch_started);
    let route_started = Instant::now();
    let distinct_seed_windows = source_seed_window_batch
        && identity_requests
            .windows(2)
            .any(|requests| requests[0].workflow.window != requests[1].workflow.window);
    let mut result = if distinct_seed_windows {
        let batch_run_id = input
            .artifact_run_id
            .as_deref()
            .unwrap_or("engine_request_batch");
        let mut results = Vec::with_capacity(identity_requests.len());
        for (index, engine_request) in identity_requests.iter().cloned().enumerate() {
            control.check_canceled()?;
            let request_id = engine_request.request_id.clone();
            let strategy_id = engine_request.strategy.strategy_id.clone();
            let market_data_bundle = bundles.get(&plan_keys[index]).cloned().ok_or_else(|| {
                EngineRuntimeError::InvalidBundle(format!(
                    "source-domain plan cache is missing candidate {index}"
                ))
            })?;
            let candidate_result =
                execute_runtime_engine_request(RuntimeEngineRequestExecutionInput {
                    engine_request,
                    market_data_bundle,
                    artifact_output_dir: input.artifact_output_dir.clone(),
                    artifact_run_id: input
                        .artifact_output_dir
                        .as_ref()
                        .map(|_| format!("{batch_run_id}_{index}")),
                })?;
            results.push(serde_json::json!({
                "request_id": request_id,
                "strategy_id": strategy_id,
                "result": candidate_result,
            }));
        }
        serde_json::json!({
            "request_count": results.len(),
            "execution_mode": "sequential",
            "results": results,
        })
    } else {
        execute_runtime_engine_request_batch_with_control(
            RuntimeEngineRequestBatchExecutionInput {
                engine_requests: input.engine_requests,
                market_data_bundle: runtime_bundle,
                source_domain: Some(RuntimeSourceDomainBatchContext { plan_keys, bundles }),
                artifact_output_dir: input.artifact_output_dir,
                artifact_run_id: input.artifact_run_id,
                result_materialization: input.result_materialization,
            },
            &control,
        )?
    };
    control.emit_post_candidate_phase_timing(
        "candidate_route_and_audit_materialization",
        route_started.elapsed().as_millis(),
    );
    let phase_started = Instant::now();
    attach_execution_identities(&mut result, &identity_requests, &sealed_content_hash, true)?;
    attach_projection_admission_diagnostics(&mut result, &identity_requests, &admissions, true)
        .map_err(EngineRuntimeError::Accounting)?;
    attach_batch_effective_scoring_contexts(&mut result, &identity_requests, &effective_contexts)
        .map_err(EngineRuntimeError::Accounting)?;
    control.emit_post_candidate_phase_timing(
        "identity_attachment",
        phase_started.elapsed().as_millis(),
    );
    let phase_started = Instant::now();
    result
        .as_object_mut()
        .ok_or_else(|| {
            EngineRuntimeError::Accounting(
                "EngineRequest batch result must be an object".to_string(),
            )
        })?
        .insert(
            "source_domain_cache".to_string(),
            source_domain_cache_evidence,
        );
    control.emit_post_candidate_phase_timing(
        "batch_result_finalization",
        phase_started.elapsed().as_millis(),
    );
    Ok(result)
}

fn recommended_chunk_size(
    workload_plan: Option<&Value>,
    candidate_total: usize,
) -> Result<usize, EngineRuntimeError> {
    let Some(plan) = workload_plan else {
        return Ok(candidate_total.max(1));
    };
    let raw = plan
        .get("recommended_chunk_size")
        .and_then(Value::as_u64)
        .ok_or_else(|| {
            EngineRuntimeError::InvalidRequest(
                "workload_plan.recommended_chunk_size must be a positive integer".to_string(),
            )
        })? as usize;
    if raw == 0 || raw > candidate_total {
        return Err(EngineRuntimeError::InvalidRequest(
            "workload_plan.recommended_chunk_size must be within candidate count".to_string(),
        ));
    }
    Ok(raw)
}

fn classify_runtime_route(request: &EngineRequestV2) -> Result<RuntimeRoute, EngineRuntimeError> {
    classify_route(request).map_err(|error| match error {
        RuntimeRouteError::Ambiguous(message) => EngineRuntimeError::InvalidRequest(message),
        RuntimeRouteError::Unsupported(message) => EngineRuntimeError::UnsupportedProfile(message),
    })
}

fn ensure_cash_quantity_runtime_supported(
    requests: &[EngineRequestV2],
) -> Result<(), EngineRuntimeError> {
    if requests
        .iter()
        .any(|request| request.simulation.perpetual_execution_spec.is_some())
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "perpetual_canonical_result_adapter_pending".into(),
        ));
    }
    if requests
        .iter()
        .any(|request| request.simulation.cash_quantity_capability.is_some())
    {
        return Err(EngineRuntimeError::UnsupportedProfile(
            "cash_quantity_runtime_adapter_unavailable".to_string(),
        ));
    }
    Ok(())
}

struct DailyRankEvaluationData {
    bundle: RuntimeMarketDataBundle,
    dates: Vec<String>,
    close: Vec<f64>,
    open: Vec<f64>,
    market_fields: BTreeMap<String, Vec<f64>>,
    candidates: Vec<DailyRankBatchCandidateInput>,
}

struct SignalEvaluationProjection {
    prepared: PreparedRuntimeStreams,
    execution_start: usize,
    execution_rows: usize,
    decision_start: usize,
    decision_rows: usize,
}

#[cfg(test)]
mod tests;

// Shared by retained execution preparation and the validation-only consumer.
fn validate_prepared_decision(
    symbol: &str,
    execution_bars: &[SourceBar],
    decision_stream_id: &str,
    decision: &PreparedDecisionBar,
) -> Result<(), EngineRuntimeError> {
    validate_prepared_decision_with_sequences(
        symbol,
        |index| {
            execution_bars
                .get(index)
                .map(|bar| bar.external_execution_sequence)
        },
        decision_stream_id,
        decision,
    )
}

fn validate_prepared_decision_with_sequences(
    symbol: &str,
    sequence_at: impl Fn(usize) -> Option<u64>,
    decision_stream_id: &str,
    decision: &PreparedDecisionBar,
) -> Result<(), EngineRuntimeError> {
    if decision.stream_id != decision_stream_id
        || decision.bar_open_timestamp.trim().is_empty()
        || decision.event_timestamp.trim().is_empty()
        || decision.available_timestamp.trim().is_empty()
        || decision.session_label.trim().is_empty()
        || ![
            decision.open,
            decision.high,
            decision.low,
            decision.close,
            decision.volume,
        ]
        .iter()
        .all(|value| value.is_finite())
    {
        return Err(EngineRuntimeError::MarketData(format!(
            "prepared decision stream metadata is invalid for {symbol}"
        )));
    }
    if decision.source_count == 0
        || decision.source_first_execution_sequence > decision.source_execution_sequence
    {
        return Err(EngineRuntimeError::MarketData(format!(
            "prepared decision lineage is invalid for {symbol}"
        )));
    }
    if let Some(index) = decision.next_execution_index {
        let execution_sequence = sequence_at(index).ok_or_else(|| {
            EngineRuntimeError::MarketData(format!(
                "prepared next execution index is out of bounds for {symbol}"
            ))
        })?;
        if execution_sequence <= decision.source_execution_sequence {
            return Err(EngineRuntimeError::MarketData(format!(
                "prepared next execution sequence is not strictly later for {symbol}"
            )));
        }
    }
    Ok(())
}
