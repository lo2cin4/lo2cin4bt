use crate::arrow_table::{ArrowColumn, ArrowTable, StringColumn};
use arrow_schema::DataType;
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
    CashSchema, CompiledRoutePlan, RuntimeRouteError,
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
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::time::Instant;
use thiserror::Error;

mod runtime_table_access;
use runtime_table_access::*;
mod accounting_inputs;
pub mod inverse_volatility;
pub(crate) mod monthly_allocation;
pub(crate) mod daily_schedules;
pub(crate) mod weight_schedule;
pub mod fixed_expiry;
pub mod first_breakout;
pub mod capital_pool;
pub mod yield_proxy;
mod cash_spot_runtime;
pub(crate) mod cash_signal;
pub(crate) use cash_spot_runtime::portfolio::cash_sources::event_window::validate_window_contract;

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
mod batch_execution;
mod batch_plans;
mod special_accounts;
use special_accounts::{run_expiring_futures, run_multivenue_perpetual};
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
    routes: Vec<CompiledRoutePlan>,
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
    cash_spot_runtime::portfolio::cash_sources::validate_cash_reset_timer(request, true)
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
    evidence: cash_spot_runtime::SharedSingleCashEvidence,
    fingerprint: Vec<(String, String)>,
}

pub fn execute_engine_request_v3_retained_with_callbacks(
    input: EngineRequestExecutionV3Input,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    let plan = compile_route(&input.engine_request)?;
    execute_planned(input, plan, materialization, canceled, progress)
}

pub(crate) fn execute_planned(
    input: EngineRequestExecutionV3Input,
    plan: CompiledRoutePlan,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    if plan.route == RuntimeRoute::MultivenuePerpetual {
        if materialization != ResultMaterializationV1::Full {
            return Err(EngineRuntimeError::UnsupportedProfile("wallet portfolio requires its full journal".into()));
        }
        return run_multivenue_perpetual(input,canceled);
    }
    if plan.route == RuntimeRoute::ExpiringFutures {
        if materialization != ResultMaterializationV1::Full {
            return Err(EngineRuntimeError::UnsupportedProfile("expiring futures require full exact journal".into()));
        }
        return run_expiring_futures(input, canceled);
    }
    execute_engine_request_v3_with_batch_source(input, plan, materialization, canceled, progress, None)
}

fn execute_engine_request_v3_with_batch_source(
    input: EngineRequestExecutionV3Input,
    plan: CompiledRoutePlan,
    materialization: ResultMaterializationV1,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    mut prepared: Option<&mut Option<std::sync::Arc<CashBatchPreparedSource>>>,
) -> Result<Value, EngineRuntimeError> {
    if materialization == ResultMaterializationV1::SummaryOnly
        && (plan.cash.is_none()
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
            .validate_v3_with_plan(plan)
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
    progress(serde_json::json!({"stage":"backtester", "phase":"source_preparation_work",
        "operation_phase":"single_source_prepare", "operation":"request_validation", "state":"started",
        "candidate_completed":0, "candidate_total":1}));
    input
        .engine_request
        .validate_v3_with_plan(plan)
        .map_err(runtime_request_error)?;
    let _seed_context = evaluation_seed_context(&input.engine_request)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    progress(serde_json::json!({"stage":"backtester", "phase":"source_preparation_work",
        "operation_phase":"single_source_prepare", "operation":"request_validation", "state":"completed",
        "candidate_completed":0, "candidate_total":1}));
    if plan.cash == Some(CashSchema::OpenQuote)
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
    let symbols = &input.engine_request.data_requirements.symbols;
    let mut captured = plan.capture_cash_evidence(symbols.len() == 1, prepared.is_some())
        .then(|| cash_spot_runtime::portfolio::PortfolioEvidenceSnapshot::new(
            &input.market_data_bundle, symbols, canceled,
        ));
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
            let evidence = cash_spot_runtime::SharedSingleCashEvidence::from_snapshot(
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
    let outside_window_next = outside_window_next_bar(&input.engine_request, plan, &runtime_bundle)?;
    apply_planned_history_window(&input.engine_request, &mut runtime_bundle, plan)?;
    if input.engine_request.strategy.decision_plan.rebalance.get("event_window").is_none() {
        runtime_bundle.release_reference_source_frames();
    }
    drop(base_bundle);
    if plan.cash.is_some() {
        let mut result = cash_spot_runtime::execute_retained_with_callbacks(
            &input.engine_request,
            plan,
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
    let mut result = execute_runtime_route(plan, RuntimeEngineRequestExecutionInput {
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

#[cfg(test)]
fn execute_runtime_engine_request(input: RuntimeEngineRequestExecutionInput) -> Result<Value, EngineRuntimeError> {
    execute_runtime_route(compile_route(&input.engine_request)?, input)
}

fn execute_runtime_route(
    plan: CompiledRoutePlan,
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
            .validate_with_plan(plan)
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

    match plan.route {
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
    let plans = compile_batch_routes(&input.engine_requests)?;
    execute_planned_batch(input, plans, request_id, canceled, progress)
}

pub(crate) fn execute_planned_batch(
    input: EngineRequestBatchExecutionV3Input,
    plans: Vec<CompiledRoutePlan>,
    request_id: &str,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, EngineRuntimeError> {
    if plans.len() != input.engine_requests.len() {
        return Err(EngineRuntimeError::InvalidRequest("one route plan required per candidate".into()));
    }
    batch_execution::execute(input, plans, request_id, canceled, progress)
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

fn compile_batch_routes(requests: &[EngineRequestV2]) -> Result<Vec<CompiledRoutePlan>, EngineRuntimeError> {
    requests.iter().map(compile_route).collect()
}

fn compile_route(request: &EngineRequestV2) -> Result<CompiledRoutePlan, EngineRuntimeError> {
    CompiledRoutePlan::compile(request).map_err(|error| match error {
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
