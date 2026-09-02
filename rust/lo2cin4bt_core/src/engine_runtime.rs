use crate::bar_aggregation::parse_utc_nanos;
use crate::computed_fields::{materialize_computed_field_specs, returns::simple_return};
use crate::daily_rank::{
    compute_feature_fields_with_dates_and_market_fields, compute_feature_fields_with_market_fields,
    evaluate_condition,
};
#[cfg(test)]
use crate::engine_request::MarketDataBundleV2;
use crate::market_data_kernel::MarketDataBundleV3;
use crate::runtime_market_data_view::{
    validate_v3_reference_identity_binding, RuntimeMarketDataBundle,
    RuntimeMarketDataOperationCounts, RuntimeMarketDataTableKind,
};
use crate::runtime_route::{
    classify_runtime_route as classify_route, is_single_asset_signal_request, RuntimeRoute,
    RuntimeRouteError,
};
use crate::{
    aggregate_time_bars, run_accounting, run_calendar_overlay_batch,
    run_daily_rank_accounting_batch, run_single_asset_calendar_same_session_batch,
    validate_bar_time_audit, AccountingConfig, AccountingInput, AccountingRiskGateConfig,
    AggregationRequest, BarAggregationError, BarAlignment as RuntimeBarAlignment, BarPriceBasisV1,
    BarSpec as RuntimeBarSpec, BarStreamSourceV1, BarTimeExpectedAggregationLineage,
    BarTimeExpectedDecisionEvidence, BarTimeTrustedActionEvidence, BarTimeValidationContext,
    BarTimestampConventionV1, BarUnit as RuntimeBarUnit, CalendarOverlayBatchInput,
    CalendarSameSessionBatchInput, CalendarSameSessionCandidateInput, CheckpointInput,
    ContractBarAlignmentV1, ContractBarSpecV1, ContractBarUnitV1, DailyRankBatchCandidateInput,
    DailyRankBatchInput, DailyRankConditionInput, DailyRankFeatureSpec, DecisionPlanV1, DerivedBar,
    EmptyBarPolicyV1, EngineRequestV2, ExecutionBarIndex, FinalPartialBarPolicyV1,
    MarketDataIndexKind, PartialBarPolicy as RuntimePartialBarPolicy, PartialBarPolicyV1,
    ResetTimerBatchInput, ResetTimerCandidateInput, SessionWindow,
    SingleAssetPositionDecisionBatchInput, SingleAssetPositionDecisionCandidateInput,
    SingleAssetSignalBatchInput, SingleAssetSignalCandidateInput, SourceBar,
    TimelineAccountingConfig, TimelinePositionPolicy,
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
use accounting_inputs::*;
mod bar_time_audit;
use bar_time_audit::*;
mod batch_plans;
use batch_plans::*;
mod calendar_execution;
use calendar_execution::*;
mod decision_bar_graph;
use decision_bar_graph::*;
mod execution_identity;
use execution_identity::*;
mod position_decision;
use position_decision::*;
mod rank_signal_execution;
use rank_signal_execution::*;
mod request_projection;
use request_projection::*;
mod workflow_window;
use workflow_window::*;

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
        self.emit_post_candidate_phase_timing(phase, phase_started.elapsed().as_millis());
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
    #[error("invalid EngineRequest: {0}")]
    InvalidRequest(String),
    #[error("invalid MarketDataBundle: {0}")]
    InvalidBundle(String),
    #[error("unsupported EngineRequest profile: {0}")]
    UnsupportedProfile(String),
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
}

impl EngineRuntimeError {
    pub fn error_code(&self) -> &'static str {
        match self {
            Self::ReferenceMaxAgeDuration(error) => error.error_code(),
            Self::SealedExecutionIdentityMismatch(_) => "sealed_execution_identity_mismatch",
            Self::PreSessionDependencyProofInvalid(_) => "pre_session_dependency_proof_invalid",
            Self::NegativeTargetShortForbidden(_) => "negative_target_short_forbidden",
            Self::Canceled => "canceled",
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
                if decision.stream_id != self.decision_stream_id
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
                    let execution = execution_bars.get(index).ok_or_else(|| {
                        EngineRuntimeError::MarketData(format!(
                            "prepared next execution index is out of bounds for {symbol}"
                        ))
                    })?;
                    if execution.external_execution_sequence <= decision.source_execution_sequence {
                        return Err(EngineRuntimeError::MarketData(format!(
                            "prepared next execution sequence is not strictly later for {symbol}"
                        )));
                    }
                }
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
    input
        .engine_request
        .validate()
        .map_err(runtime_request_error)?;
    validate_sealed_execution_identity_request(&input.engine_request)?;
    let identity_request = input.engine_request.clone();
    let sealed_content_hash = input.market_data_bundle.seal.content_hash.clone();
    let mut runtime_bundle = RuntimeMarketDataBundle::from_v3(
        &input.engine_request,
        &input.market_data_bundle,
        &input.market_data_bundle_root,
    )
    .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
    apply_workflow_history_window(&input.engine_request, &mut runtime_bundle)?;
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
    Ok(result)
}

fn execute_runtime_engine_request(
    input: RuntimeEngineRequestExecutionInput,
) -> Result<Value, EngineRuntimeError> {
    input
        .engine_request
        .validate()
        .map_err(runtime_request_error)?;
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
    let expected_window = input.engine_requests[0].workflow.window.clone();
    let identity_requests = input.engine_requests.clone();
    let sealed_content_hash = input.market_data_bundle.seal.content_hash.clone();
    for request in &input.engine_requests {
        request.validate().map_err(runtime_request_error)?;
        validate_sealed_execution_identity_request(request)?;
        if request.workflow.window != expected_window {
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
    let base_bundle = RuntimeMarketDataBundle::from_v3_base_with_counts(
        first_request,
        &input.market_data_bundle,
        &input.market_data_bundle_root,
        &mut operation_counts,
    )
    .map_err(EngineRuntimeError::SealedExecutionIdentityMismatch)?;
    let source_domain_started = Instant::now();
    for request in &input.engine_requests {
        validate_bundle_request_binding(request, &base_bundle)?;
    }
    let mut plan_keys = Vec::with_capacity(input.engine_requests.len());
    let mut bundles = BTreeMap::new();
    for request in &input.engine_requests {
        let plan_key = base_bundle
            .source_domain_plan_key(request)
            .map_err(EngineRuntimeError::InvalidBundle)?;
        if !bundles.contains_key(&plan_key) {
            let mut materialized = base_bundle
                .materialize_source_domain_fields_with_counts(request, &mut operation_counts)
                .map_err(EngineRuntimeError::InvalidBundle)?;
            apply_workflow_history_window(request, &mut materialized)?;
            bundles.insert(plan_key.clone(), materialized);
        }
        plan_keys.push(plan_key);
    }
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
    let mut result = execute_runtime_engine_request_batch_with_control(
        RuntimeEngineRequestBatchExecutionInput {
            engine_requests: input.engine_requests,
            market_data_bundle: runtime_bundle,
            source_domain: Some(RuntimeSourceDomainBatchContext { plan_keys, bundles }),
            artifact_output_dir: input.artifact_output_dir,
            artifact_run_id: input.artifact_run_id,
            result_materialization: input.result_materialization,
        },
        &control,
    )?;
    control.emit_phase_timing("candidate_route_and_audit_materialization", route_started);
    let phase_started = Instant::now();
    attach_execution_identities(&mut result, &identity_requests, &sealed_content_hash, true)?;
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
