use std::collections::{BTreeMap, BTreeSet};

use chrono::DateTime;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};

use crate::candidate_identity::{
    canonical_parameter_suffix, parse_candidate_id, validate_base_strategy_id,
};
use crate::config::{
    ConfigError, ReferenceMaxAgeDurationError, StrategyModeId, StrategyPresetId, StrategyProfileId,
    WorkflowId,
};

pub const ENGINE_REQUEST_SCHEMA_VERSION: &str = "engine_request.v2";
pub const ENGINE_REQUEST_CONTRACT_ID: &str = "lo2cin4bt.engine_request.v2";
pub const BAR_TIME_CONTRACT_SCHEMA_VERSION: &str = "bar_time_contract.v1";
pub const BAR_TIME_CONTRACT_ID: &str = "lo2cin4bt.bar_time_contract.v1";
pub const MARKET_DATA_BUNDLE_SCHEMA_VERSION: &str = "market_data_bundle.v3";
pub const MARKET_DATA_BUNDLE_CONTRACT_ID: &str = "lo2cin4bt.market_data_bundle.v3";
#[cfg(test)]
pub(crate) const MARKET_DATA_BUNDLE_V2_SCHEMA_VERSION: &str = "market_data_bundle.v2";
#[cfg(test)]
pub(crate) const MARKET_DATA_BUNDLE_V2_CONTRACT_ID: &str = "lo2cin4bt.market_data_bundle.v2";
pub const EXTERNAL_FEATURE_TIME_SCHEMA_VERSION: &str = "external_feature_time.v1";
pub const EXTERNAL_FEATURE_TIME_CONTRACT_ID: &str = "lo2cin4bt.external_feature_time.v1";
pub const EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON: &str =
    "available_time <= order_cutoff < destination_session_open";
const EXTERNAL_FEATURE_REPLAY_EVIDENCE_FIELDS: [&str; 9] = [
    "source_row_id",
    "value",
    "event_timestamp",
    "available_timestamp",
    "source_session_label",
    "destination_session_label",
    "order_cutoff_timestamp",
    "destination_open_timestamp",
    "scheduled_close_timestamp",
];

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EngineRequestV2 {
    pub schema_version: String,
    pub contract_id: String,
    pub request_id: String,
    pub request_hash: String,
    pub strategy: StrategyRequestV2,
    pub workflow: WorkflowRequestV1,
    pub data_requirements: DataRequirementsV2,
    pub simulation: SimulationRequestV2,
    pub outputs: OutputRequestV1,
    pub lineage: RequestLineageV1,
}

impl EngineRequestV2 {
    /// Validates contract invariants which JSON shape validation alone cannot prove.
    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            self.schema_version == ENGINE_REQUEST_SCHEMA_VERSION,
            format!("schema_version must be {ENGINE_REQUEST_SCHEMA_VERSION}"),
        )?;
        ensure(
            self.contract_id == ENGINE_REQUEST_CONTRACT_ID,
            format!("contract_id must be {ENGINE_REQUEST_CONTRACT_ID}"),
        )?;
        ensure(
            !self.request_id.trim().is_empty(),
            "request_id must not be empty",
        )?;
        validate_base_strategy_id(&self.strategy.base_strategy_id)
            .map_err(ConfigError::InvalidEngineRequest)?;
        let (candidate_base, candidate_workflow, candidate_suffix) =
            parse_candidate_id(&self.strategy.strategy_id)
                .map_err(ConfigError::InvalidEngineRequest)?;
        ensure(
            candidate_base == self.strategy.base_strategy_id,
            "strategy.strategy_id base segment must match strategy.base_strategy_id",
        )?;
        ensure(
            candidate_workflow == workflow_id_str(self.workflow.workflow_id),
            "strategy.strategy_id workflow segment must match workflow.workflow_id",
        )?;
        let expected_parameter_suffix =
            canonical_parameter_suffix(&self.workflow.resolved_parameters)
                .map_err(ConfigError::InvalidEngineRequest)?;
        ensure(
            candidate_suffix == expected_parameter_suffix,
            "strategy.strategy_id parameter suffix must match workflow.resolved_parameters",
        )?;
        ensure(
            !self.data_requirements.symbols.is_empty(),
            "data_requirements.symbols must not be empty",
        )?;
        ensure(
            self.data_requirements.bundle_schema_version == MARKET_DATA_BUNDLE_SCHEMA_VERSION,
            format!(
                "data_requirements.bundle_schema_version must be {MARKET_DATA_BUNDLE_SCHEMA_VERSION}"
            ),
        )?;
        let mut legacy_provider_paths = Vec::new();
        collect_legacy_time_field_paths(
            &self.data_requirements.provider_config,
            "data_requirements.provider_config",
            &mut legacy_provider_paths,
        );
        legacy_provider_paths.sort();
        ensure(
            legacy_provider_paths.is_empty(),
            format!(
                "data_requirements.provider_config must not contain legacy time fields: {}",
                legacy_provider_paths.join(", ")
            ),
        )?;
        self.data_requirements.bar_time.validate(
            &self.data_requirements.provider,
            &self.strategy.stream_binding,
        )?;
        let session_model = &self.data_requirements.bar_time.session_model;
        let mut external_feature_ids = BTreeSet::new();
        for feature in &self.data_requirements.external_features {
            feature.validate(&self.strategy.stream_binding, session_model)?;
            ensure(
                external_feature_ids.insert(feature.feature_id.as_str()),
                format!(
                    "EngineRequest external feature identity feature_id must be unique: {}",
                    feature.feature_id
                ),
            )?;
        }
        ensure(
            self.simulation.account.starting_balance.is_finite()
                && self.simulation.account.starting_balance > 0.0,
            "simulation.account.starting_balance must be positive and finite",
        )?;
        ensure(
            self.simulation.account.leverage_limit.is_finite()
                && self.simulation.account.leverage_limit >= 1.0,
            "simulation.account.leverage_limit must be at least 1",
        )?;
        if self.simulation.account.account_type == AccountType::Cash {
            ensure(
                self.simulation.account.leverage_limit == 1.0,
                "cash accounts require leverage_limit=1",
            )?;
        }
        ensure(
            self.simulation.account.position_mode == self.simulation.venue.oms_type,
            "simulation.account.position_mode must match venue.oms_type",
        )?;
        ensure(
            !self.simulation.venue.venue_id.trim().is_empty(),
            "simulation.venue.venue_id must not be empty",
        )?;
        ensure(
            self.outputs.result_contract == "canonical_result_bundle.v1",
            "outputs.result_contract must be canonical_result_bundle.v1",
        )?;
        ensure(
            self.outputs.validation_contract == "result_validation_report.v1",
            "outputs.validation_contract must be result_validation_report.v1",
        )?;

        let symbol_count = self
            .data_requirements
            .symbols
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>()
            .len();
        ensure(
            symbol_count == self.data_requirements.symbols.len(),
            "data_requirements.symbols must be unique",
        )?;
        let operation_count = self
            .strategy
            .decision_plan
            .required_operations
            .iter()
            .collect::<BTreeSet<_>>()
            .len();
        ensure(
            operation_count == self.strategy.decision_plan.required_operations.len(),
            "strategy.decision_plan.required_operations must be unique",
        )?;
        let action_count = self
            .strategy
            .decision_plan
            .required_actions
            .iter()
            .collect::<BTreeSet<_>>()
            .len();
        ensure(
            action_count == self.strategy.decision_plan.required_actions.len(),
            "strategy.decision_plan.required_actions must be unique",
        )?;
        validate_position_decision_contract(self)?;
        validate_timeline_target_actions(self)?;
        validate_simultaneous_signal_policy(self)?;
        validate_allocation_route(self)?;

        if self.workflow.run_scope == RunScopeId::MatrixBatch {
            ensure(
                !self.workflow.parameter_domains.is_empty(),
                "matrix_batch requires parameter_domains",
            )?;
        }
        if matches!(
            self.workflow.run_scope,
            RunScopeId::ValidationTrainWindow | RunScopeId::ValidationTestWindow
        ) {
            ensure(
                self.workflow.window.is_some(),
                "validation window requests require workflow.window",
            )?;
        }
        for key in self.workflow.resolved_parameters.keys() {
            ensure(
                self.workflow.parameter_domains.contains_key(key),
                format!("resolved parameter is not declared: {key}"),
            )?;
        }

        let computed_hash = self.computed_hash()?;
        ensure(
            self.request_hash == computed_hash,
            "request_hash does not match canonical request content",
        )
    }

    pub fn computed_hash(&self) -> Result<String, ConfigError> {
        let mut value = serde_json::to_value(self)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        let Value::Object(ref mut fields) = value else {
            return Err(ConfigError::EngineRequestSerialization(
                "request did not serialize to an object".to_string(),
            ));
        };
        fields.remove("request_hash");
        let encoded = serde_json::to_vec(&value)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyRequestV2 {
    pub base_strategy_id: String,
    pub strategy_id: String,
    pub strategy_mode_id: StrategyModeId,
    pub strategy_profile_id: StrategyProfileId,
    pub strategy_preset_id: Option<StrategyPresetId>,
    pub plan_hash: String,
    pub profile_contract: Value,
    pub stream_binding: StrategyStreamBindingV1,
    pub decision_plan: DecisionPlanV1,
}

fn workflow_id_str(workflow_id: WorkflowId) -> &'static str {
    match workflow_id {
        WorkflowId::SingleBacktest => "single_backtest",
        WorkflowId::ParameterMatrix => "parameter_matrix",
        WorkflowId::WalkForwardAnalysis => "walk_forward_analysis",
        WorkflowId::RollingValidation => "rolling_validation",
        WorkflowId::Statanalyser => "statanalyser",
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StrategyStreamBindingV1 {
    pub execution_stream_id: String,
    pub decision_stream_id: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarTimeContractV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub session_model: BarSessionModelV1,
    pub timestamp_model: BarTimestampModelV1,
    pub price_model: BarPriceModelV1,
    pub streams: Vec<BarStreamV1>,
}

impl BarTimeContractV1 {
    fn validate(
        &self,
        provider: &str,
        binding: &StrategyStreamBindingV1,
    ) -> Result<(), ConfigError> {
        ensure(
            self.schema_version == BAR_TIME_CONTRACT_SCHEMA_VERSION,
            format!("bar_time.schema_version must be {BAR_TIME_CONTRACT_SCHEMA_VERSION}"),
        )?;
        ensure(
            self.contract_id == BAR_TIME_CONTRACT_ID,
            format!("bar_time.contract_id must be {BAR_TIME_CONTRACT_ID}"),
        )?;
        ensure(
            !self.session_model.calendar_id.trim().is_empty(),
            "bar_time.session_model.calendar_id must not be empty",
        )?;
        ensure(
            !self.session_model.timezone.trim().is_empty(),
            "bar_time.session_model.timezone must not be empty",
        )?;
        ensure(
            !self.streams.is_empty(),
            "bar_time.streams must not be empty",
        )?;

        let mut streams_by_id = BTreeMap::new();
        for stream in &self.streams {
            ensure(
                valid_stream_id(&stream.stream_id),
                format!("invalid bar_time stream_id: {}", stream.stream_id),
            )?;
            ensure(
                streams_by_id
                    .insert(stream.stream_id.as_str(), stream)
                    .is_none(),
                format!("duplicate bar_time stream_id: {}", stream.stream_id),
            )?;
            stream.validate()?;
        }

        let execution_streams = self
            .streams
            .iter()
            .filter(|stream| stream.role == BarStreamRoleV1::Execution)
            .collect::<Vec<_>>();
        ensure(
            execution_streams.len() == 1,
            "bar_time requires exactly one execution stream",
        )?;
        let execution_stream = execution_streams[0];
        let BarStreamSourceV1::External { provider_id } = &execution_stream.source else {
            return Err(ConfigError::InvalidEngineRequest(
                "bar_time execution stream source must be external".to_string(),
            ));
        };
        ensure(
            !provider.trim().is_empty() && provider_id == provider,
            "bar_time execution provider_id must match data_requirements.provider",
        )?;
        ensure(
            binding.execution_stream_id == execution_stream.stream_id,
            "strategy.stream_binding.execution_stream_id must identify the execution stream",
        )?;

        for stream in &self.streams {
            let BarStreamSourceV1::Derived {
                parent_stream_id, ..
            } = &stream.source
            else {
                continue;
            };
            ensure(
                stream.role == BarStreamRoleV1::Decision,
                format!(
                    "derived stream {} must have decision role",
                    stream.stream_id
                ),
            )?;
            let parent = streams_by_id
                .get(parent_stream_id.as_str())
                .ok_or_else(|| {
                    ConfigError::InvalidEngineRequest(format!(
                        "derived stream {} parent_stream_id {} is missing",
                        stream.stream_id, parent_stream_id
                    ))
                })?;
            ensure(
                stream.bar_spec.is_strictly_coarser_than(&parent.bar_spec),
                format!(
                    "derived stream {} must be strictly coarser than parent {}",
                    stream.stream_id, parent_stream_id
                ),
            )?;

            let mut seen = BTreeSet::new();
            let mut current = stream;
            loop {
                ensure(
                    seen.insert(current.stream_id.as_str()),
                    format!(
                        "derived stream lineage contains a cycle at {}",
                        current.stream_id
                    ),
                )?;
                let BarStreamSourceV1::Derived {
                    parent_stream_id, ..
                } = &current.source
                else {
                    break;
                };
                current = streams_by_id
                    .get(parent_stream_id.as_str())
                    .copied()
                    .ok_or_else(|| {
                        ConfigError::InvalidEngineRequest(format!(
                            "derived stream {} parent_stream_id {} is missing",
                            current.stream_id, parent_stream_id
                        ))
                    })?;
            }
        }

        let decision_stream = streams_by_id
            .get(binding.decision_stream_id.as_str())
            .copied()
            .ok_or_else(|| {
                ConfigError::InvalidEngineRequest(format!(
                    "strategy.stream_binding.decision_stream_id {} is missing",
                    binding.decision_stream_id
                ))
            })?;
        if decision_stream.stream_id != execution_stream.stream_id {
            ensure(
                decision_stream.role == BarStreamRoleV1::Decision,
                "strategy.stream_binding.decision_stream_id must identify a decision stream",
            )?;
            let mut seen = BTreeSet::new();
            let mut current = decision_stream;
            loop {
                ensure(
                    seen.insert(current.stream_id.as_str()),
                    "strategy.stream_binding decision lineage contains a cycle",
                )?;
                let BarStreamSourceV1::Derived {
                    parent_stream_id, ..
                } = &current.source
                else {
                    return Err(ConfigError::InvalidEngineRequest(
                        "strategy.stream_binding decision lineage must terminate at the execution stream"
                            .to_string(),
                    ));
                };
                current = streams_by_id
                    .get(parent_stream_id.as_str())
                    .copied()
                    .ok_or_else(|| {
                        ConfigError::InvalidEngineRequest(format!(
                            "strategy.stream_binding decision parent {} is missing",
                            parent_stream_id
                        ))
                    })?;
                if current.stream_id == execution_stream.stream_id {
                    break;
                }
            }
        }

        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarSessionModelV1 {
    pub calendar_id: String,
    pub timezone: String,
    pub session_scope: BarSessionScopeV1,
    pub session_label_policy: SessionLabelPolicy,
    pub non_session_bar_policy: NonSessionBarPolicyV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarSessionScopeV1 {
    Regular,
    #[serde(rename = "24x7")]
    TwentyFourSeven,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NonSessionBarPolicyV1 {
    Reject,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarTimestampModelV1 {
    pub time_standard: BarTimeStandardV1,
    pub precision: BarTimestampPrecisionV1,
    pub clock: BarClockV1,
    pub ordering: BarOrderingV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum BarTimeStandardV1 {
    #[serde(rename = "UTC")]
    Utc,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarTimestampPrecisionV1 {
    Nanosecond,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarClockV1 {
    HistoricalAvailableTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarOrderingV1 {
    AvailableTimeThenEventTimeThenExternalExecutionSequenceThenLifecycleStageThenStreamIdThenSourceSequence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarPriceModelV1 {
    pub price_basis: BarPriceBasisV1,
    pub corporate_action_policy: CorporateActionPolicyV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarPriceBasisV1 {
    Raw,
    SplitAdjusted,
    SplitDividendAdjusted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CorporateActionPolicyV1 {
    ProviderApplied,
    SeparateEvents,
    NotAvailable,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarStreamV1 {
    pub stream_id: String,
    pub role: BarStreamRoleV1,
    pub source: BarStreamSourceV1,
    pub bar_spec: ContractBarSpecV1,
    pub timestamp_semantics: BarTimestampSemanticsV1,
}

impl BarStreamV1 {
    fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            self.bar_spec.step > 0,
            format!("stream {} bar_spec.step must be positive", self.stream_id),
        )?;
        if matches!(
            self.bar_spec.unit,
            ContractBarUnitV1::Week | ContractBarUnitV1::Month
        ) {
            ensure(
                self.bar_spec.alignment == ContractBarAlignmentV1::CalendarPeriodStart,
                format!(
                    "weekly/monthly stream {} requires calendar_period_start alignment",
                    self.stream_id
                ),
            )?;
        }
        for (field, value) in [
            (
                "bar_open_time_column",
                self.timestamp_semantics.bar_open_time_column.as_str(),
            ),
            (
                "bar_close_time_column",
                self.timestamp_semantics.bar_close_time_column.as_str(),
            ),
            (
                "available_time_column",
                self.timestamp_semantics.available_time_column.as_str(),
            ),
            (
                "session_label_column",
                self.timestamp_semantics.session_label_column.as_str(),
            ),
        ] {
            ensure(
                !value.trim().is_empty(),
                format!("stream {} {field} must not be empty", self.stream_id),
            )?;
        }
        match &self.source {
            BarStreamSourceV1::External { provider_id } => ensure(
                !provider_id.trim().is_empty(),
                format!(
                    "external stream {} provider_id must not be empty",
                    self.stream_id
                ),
            ),
            BarStreamSourceV1::Derived {
                parent_stream_id, ..
            } => ensure(
                valid_stream_id(parent_stream_id),
                format!(
                    "derived stream {} has invalid parent_stream_id",
                    self.stream_id
                ),
            ),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarStreamRoleV1 {
    Execution,
    Decision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BarStreamSourceV1 {
    External {
        provider_id: String,
    },
    Derived {
        parent_stream_id: String,
        aggregation_engine: AggregationEngineV1,
        empty_bar_policy: EmptyBarPolicyV1,
        partial_first_bar_policy: PartialBarPolicyV1,
        partial_final_bar_policy: FinalPartialBarPolicyV1,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AggregationEngineV1 {
    SharedRust,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EmptyBarPolicyV1 {
    Omit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PartialBarPolicyV1 {
    Omit,
    Emit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FinalPartialBarPolicyV1 {
    Omit,
    Emit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContractBarSpecV1 {
    pub aggregation: BarAggregationKindV1,
    pub step: u32,
    pub unit: ContractBarUnitV1,
    pub price_type: BarPriceTypeV1,
    pub alignment: ContractBarAlignmentV1,
}

impl ContractBarSpecV1 {
    fn is_strictly_coarser_than(&self, parent: &Self) -> bool {
        if self.step == 0 || parent.step == 0 {
            return false;
        }
        if matches!(
            (self.unit, parent.unit),
            (
                ContractBarUnitV1::Minute | ContractBarUnitV1::Hour,
                ContractBarUnitV1::Minute | ContractBarUnitV1::Hour
            )
        ) {
            let child_minutes = u64::from(self.step)
                * if self.unit == ContractBarUnitV1::Hour {
                    60
                } else {
                    1
                };
            let parent_minutes = u64::from(parent.step)
                * if parent.unit == ContractBarUnitV1::Hour {
                    60
                } else {
                    1
                };
            return child_minutes > parent_minutes && child_minutes % parent_minutes == 0;
        }
        if self.unit == ContractBarUnitV1::Month && parent.unit == ContractBarUnitV1::Week {
            return false;
        }
        let child_order = self.unit.order();
        let parent_order = parent.unit.order();
        if child_order != parent_order {
            return child_order > parent_order;
        }
        self.step > parent.step && self.step.is_multiple_of(parent.step)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarAggregationKindV1 {
    Time,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractBarUnitV1 {
    Minute,
    Hour,
    Day,
    Week,
    Month,
}

impl ContractBarUnitV1 {
    fn order(self) -> u8 {
        match self {
            Self::Minute => 0,
            Self::Hour => 1,
            Self::Day => 2,
            Self::Week => 3,
            Self::Month => 4,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarPriceTypeV1 {
    Last,
    Bid,
    Ask,
    Mid,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContractBarAlignmentV1 {
    SessionOpen,
    CalendarPeriodStart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BarTimestampSemanticsV1 {
    pub timestamp_convention: BarTimestampConventionV1,
    pub interval_boundary: BarIntervalBoundaryV1,
    pub bar_open_time_column: String,
    pub bar_close_time_column: String,
    pub available_time_column: String,
    pub session_label_column: String,
    pub availability_policy: BarAvailabilityPolicyV1,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarTimestampConventionV1 {
    BarOpen,
    BarClose,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarIntervalBoundaryV1 {
    LeftOpenRightClosed,
    LeftClosedRightOpen,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BarAvailabilityPolicyV1 {
    BarClose,
    ExplicitTimestamp,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DecisionPlanV1 {
    pub factor_pipeline: Value,
    pub computed_fields: Vec<Value>,
    pub signals: Value,
    pub selection: Value,
    pub allocation: Value,
    pub rebalance: Value,
    pub required_operations: Vec<OperationId>,
    pub required_actions: Vec<TimelineActionId>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowRequestV1 {
    pub workflow_id: WorkflowId,
    pub run_scope: RunScopeId,
    pub parameter_domains: BTreeMap<String, Value>,
    pub resolved_parameters: BTreeMap<String, Value>,
    pub combo_guard: Value,
    pub window: Option<WorkflowWindowV1>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkflowWindowV1 {
    pub history_start: String,
    pub start: String,
    pub end: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestWindowV1 {
    pub start: String,
    pub end: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureTimeV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub feature_id: String,
    pub source: ExternalFeatureSourceV1,
    pub field: String,
    pub bar_spec: ExternalFeatureBarSpecV1,
    pub calendar_id: String,
    pub timezone: String,
    pub availability: ExternalFeatureAvailabilityV1,
    pub alignment: ExternalFeatureAlignmentV1,
    pub validator_replay: ExternalFeatureValidatorReplayV1,
}

impl ExternalFeatureTimeV1 {
    fn validate(
        &self,
        binding: &StrategyStreamBindingV1,
        session_model: &BarSessionModelV1,
    ) -> Result<(), ConfigError> {
        ensure(
            self.schema_version == EXTERNAL_FEATURE_TIME_SCHEMA_VERSION,
            format!(
                "EngineRequest external feature identity schema_version must be {EXTERNAL_FEATURE_TIME_SCHEMA_VERSION}"
            ),
        )?;
        ensure(
            self.contract_id == EXTERNAL_FEATURE_TIME_CONTRACT_ID,
            format!(
                "EngineRequest external feature identity contract_id must be {EXTERNAL_FEATURE_TIME_CONTRACT_ID}"
            ),
        )?;
        ensure(
            valid_stream_id(&self.feature_id),
            format!(
                "EngineRequest external feature identity has invalid feature_id: {}",
                self.feature_id
            ),
        )?;
        ensure(
            !self.field.trim().is_empty()
                && !self.calendar_id.trim().is_empty()
                && !self.timezone.trim().is_empty(),
            format!(
                "EngineRequest external feature identity {} requires field, calendar_id and timezone",
                self.feature_id
            ),
        )?;
        self.source.validate(&self.feature_id)?;
        self.bar_spec.validate(&self.feature_id)?;
        self.availability
            .validate(&self.source, &self.feature_id, &self.bar_spec)?;
        self.alignment
            .validate(&self.feature_id, binding, session_model)?;
        self.validator_replay.validate(&self.feature_id)
    }

    pub(crate) fn result_identity_value(&self) -> Result<Value, ConfigError> {
        let mut identity = serde_json::to_value(self)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        let availability = identity
            .get_mut("availability")
            .and_then(Value::as_object_mut)
            .ok_or_else(|| {
                ConfigError::EngineRequestSerialization(
                    "external feature identity availability did not serialize as an object"
                        .to_string(),
                )
            })?;
        availability.remove("display_value").ok_or_else(|| {
            ConfigError::EngineRequestSerialization(
                "external feature identity display_value is missing".to_string(),
            )
        })?;
        Ok(identity)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalFeatureSourceV1 {
    ProviderBars {
        provider_id: String,
        symbol: String,
        window: ExternalFeatureProviderWindowV1,
    },
    LocalFile {
        path: String,
        event_time_column: String,
        available_time_column: String,
    },
}

impl ExternalFeatureSourceV1 {
    fn validate(&self, feature_id: &str) -> Result<(), ConfigError> {
        match self {
            Self::ProviderBars {
                provider_id,
                symbol,
                window,
            } => {
                ensure(
                    !provider_id.trim().is_empty() && !symbol.trim().is_empty(),
                    format!(
                        "EngineRequest external feature identity {feature_id} provider source requires provider_id and symbol"
                    ),
                )?;
                let start = DateTime::parse_from_rfc3339(&window.start).map_err(|error| {
                    ConfigError::InvalidEngineRequest(format!(
                        "EngineRequest external feature identity {feature_id} source.window.start is invalid: {error}"
                    ))
                })?;
                let end = DateTime::parse_from_rfc3339(&window.end_exclusive).map_err(|error| {
                    ConfigError::InvalidEngineRequest(format!(
                        "EngineRequest external feature identity {feature_id} source.window.end_exclusive is invalid: {error}"
                    ))
                })?;
                ensure(
                    start < end,
                    format!(
                        "EngineRequest external feature identity {feature_id} requires source.window.start < source.window.end_exclusive"
                    ),
                )
            }
            Self::LocalFile {
                path,
                event_time_column,
                available_time_column,
            } => ensure(
                !path.trim().is_empty()
                    && !event_time_column.trim().is_empty()
                    && !available_time_column.trim().is_empty(),
                format!(
                    "EngineRequest external feature identity {feature_id} local source requires path and timestamp columns"
                ),
            ),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureProviderWindowV1 {
    pub start: String,
    pub end_exclusive: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureBarSpecV1 {
    pub aggregation: String,
    pub step: usize,
    pub unit: String,
    pub price_type: String,
    pub partial_final_bar_policy: String,
}

impl ExternalFeatureBarSpecV1 {
    fn validate(&self, feature_id: &str) -> Result<(), ConfigError> {
        ensure(
            self.aggregation == "time"
                && self.step > 0
                && matches!(
                    self.unit.as_str(),
                    "minute" | "hour" | "session" | "day" | "week" | "month"
                )
                && self.price_type == "last"
                && matches!(self.partial_final_bar_policy.as_str(), "emit" | "omit"),
            format!("EngineRequest external feature identity {feature_id} bar_spec is invalid"),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "model", deny_unknown_fields)]
pub enum ExternalFeatureAvailabilityV1 {
    #[serde(rename = "provider_session_close_plus_assumed_lag")]
    ProviderSessionClosePlusAssumedLag {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        display_value: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
    #[serde(rename = "provider_bar_close_plus_assumed_lag")]
    ProviderBarClosePlusAssumedLag {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        display_value: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
    #[serde(rename = "explicit_column")]
    ExplicitColumn {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        display_value: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
}

impl ExternalFeatureAvailabilityV1 {
    fn validate(
        &self,
        source: &ExternalFeatureSourceV1,
        feature_id: &str,
        bar_spec: &ExternalFeatureBarSpecV1,
    ) -> Result<(), ConfigError> {
        let common_valid = match self {
            Self::ProviderSessionClosePlusAssumedLag {
                display_value,
                event_time_field,
                available_time_field,
                ..
            }
            | Self::ProviderBarClosePlusAssumedLag {
                display_value,
                event_time_field,
                available_time_field,
                ..
            }
            | Self::ExplicitColumn {
                display_value,
                event_time_field,
                available_time_field,
                ..
            } => {
                !display_value.trim().is_empty()
                    && event_time_field == "event_timestamp"
                    && available_time_field == "available_timestamp"
            }
        };
        let compatible = match (source, self) {
            (
                ExternalFeatureSourceV1::ProviderBars { .. },
                Self::ProviderSessionClosePlusAssumedLag {
                    lag,
                    lag_semantics,
                    identity_component,
                    ..
                },
            ) => {
                valid_pt_seconds(lag)
                    && lag_semantics == "fixture_assumption_not_historical_provider_fact"
                    && valid_stream_id(identity_component)
            }
            (
                ExternalFeatureSourceV1::ProviderBars { .. },
                Self::ProviderBarClosePlusAssumedLag {
                    lag,
                    lag_semantics,
                    identity_component,
                    ..
                },
            ) => {
                valid_pt_seconds(lag)
                    && lag_semantics == "fixture_assumption_not_historical_provider_fact"
                    && valid_stream_id(identity_component)
            }
            (
                ExternalFeatureSourceV1::LocalFile { .. },
                Self::ExplicitColumn {
                    lag,
                    lag_semantics,
                    identity_component,
                    ..
                },
            ) => {
                lag == "PT0S"
                    && lag_semantics == "not_applicable_explicit_column"
                    && identity_component == "explicit_available_time"
            }
            _ => false,
        };
        let bar_model_valid = match self {
            Self::ProviderBarClosePlusAssumedLag { .. } => {
                matches!(bar_spec.unit.as_str(), "minute" | "hour")
            }
            Self::ProviderSessionClosePlusAssumedLag { .. } => {
                !matches!(bar_spec.unit.as_str(), "minute" | "hour")
            }
            Self::ExplicitColumn { .. } => true,
        };
        ensure(
            common_valid && compatible && bar_model_valid,
            format!(
                "EngineRequest external feature identity {feature_id} source/availability is invalid"
            ),
        )?;
        let max_age = match self {
            Self::ProviderSessionClosePlusAssumedLag { max_age, .. }
            | Self::ProviderBarClosePlusAssumedLag { max_age, .. }
            | Self::ExplicitColumn { max_age, .. } => max_age,
        };
        parse_external_feature_max_age_ns_typed(max_age)
            .map(|_| ())
            .map_err(ConfigError::ReferenceMaxAgeDuration)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureAlignmentV1 {
    pub destination_execution_stream_id: String,
    pub destination_calendar_id: String,
    pub destination_timezone: String,
    pub session_relation: String,
    pub carry_policy: String,
    pub order_cutoff: ExternalFeatureOrderCutoffV1,
    pub close_action: String,
    pub missing_destination_close: String,
}

impl ExternalFeatureAlignmentV1 {
    fn validate(
        &self,
        feature_id: &str,
        binding: &StrategyStreamBindingV1,
        session_model: &BarSessionModelV1,
    ) -> Result<(), ConfigError> {
        ensure(
            self.destination_execution_stream_id == binding.execution_stream_id
                && self.destination_calendar_id == session_model.calendar_id
                && self.destination_timezone == session_model.timezone
                && self.session_relation == "same_official_session_label"
                && self.carry_policy == "forbidden"
                && self.order_cutoff.model == "explicit_utc_timestamp_evidence"
                && self.order_cutoff.timestamp_field == "order_cutoff_timestamp"
                && self.order_cutoff.destination_open_field == "destination_open_timestamp"
                && self.order_cutoff.comparison == EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON
                && self.close_action == "pre_scheduled_destination_session_close"
                && self.missing_destination_close == "fail_run",
            format!("EngineRequest external feature identity {feature_id} alignment is invalid"),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureOrderCutoffV1 {
    pub model: String,
    pub timestamp_field: String,
    pub destination_open_field: String,
    pub comparison: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureValidatorReplayV1 {
    pub source: String,
    pub policy: String,
    pub evidence_fields: Vec<String>,
}

impl ExternalFeatureValidatorReplayV1 {
    fn validate(&self, feature_id: &str) -> Result<(), ConfigError> {
        ensure(
            self.source == "raw_market_data_bundle_v3_tables"
                && self.policy == "non_circular_recompute"
                && self.evidence_fields
                    == EXTERNAL_FEATURE_REPLAY_EVIDENCE_FIELDS
                        .iter()
                        .map(|field| (*field).to_string())
                        .collect::<Vec<_>>(),
            format!(
                "EngineRequest external feature identity {feature_id} validator_replay is invalid"
            ),
        )
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataRequirementsV2 {
    pub bundle_schema_version: String,
    pub provider: String,
    pub symbols: Vec<String>,
    pub provider_config: Value,
    pub universe_config: Value,
    pub bar_time: BarTimeContractV1,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub start_policy: Option<String>,
    pub external_features: Vec<ExternalFeatureTimeV1>,
    pub benchmark: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulationRequestV2 {
    pub account: AccountRequestV1,
    pub venue: VenueRequestV1,
    pub clock: ClockRequestV1,
    pub fill_model: Value,
    pub risk: Value,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountRequestV1 {
    pub base_currency: String,
    pub balance_mode: BalanceMode,
    pub starting_balance: f64,
    pub position_mode: PositionMode,
    pub account_type: AccountType,
    pub leverage_limit: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VenueRequestV1 {
    pub venue_id: String,
    pub oms_type: PositionMode,
    pub book_type: BookType,
    pub routing: RoutingMode,
    pub settlement_days: u32,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClockRequestV1 {
    pub mode: ClockMode,
    pub event_ordering: EventOrdering,
    pub tie_breaker: EventTieBreaker,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OutputRequestV1 {
    pub result_contract: String,
    pub validation_contract: String,
    pub requested: Value,
    pub metricstracker: Value,
    pub statanalyser: Value,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestLineageV1 {
    pub source_schema_version: String,
    pub source_config_hash: String,
    pub plan_hash: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RunScopeId {
    Single,
    MatrixBatch,
    ValidationTrainWindow,
    ValidationTestWindow,
    Statistics,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BalanceMode {
    NormalizedEquity,
    Cash,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionMode {
    Netting,
    Hedging,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AccountType {
    Cash,
    Margin,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BookType {
    Bar,
    L1Mbp,
    L2Mbp,
    L3Mbo,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RoutingMode {
    Simulated,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClockMode {
    HistoricalEventTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventOrdering {
    EventTimeThenSequence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventTieBreaker {
    SourceThenSequence,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TimelineActionId {
    #[serde(rename = "apply_position_decision")]
    ApplyPositionDecision,
    #[serde(rename = "enter")]
    Enter,
    #[serde(rename = "exit")]
    Exit,
    #[serde(rename = "flatten")]
    Flatten,
    #[serde(rename = "set_target_weights")]
    SetTargetWeights,
}

fn validate_allocation_route(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let method = request
        .strategy
        .decision_plan
        .allocation
        .get("method")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let executable = [
        "equal_weight",
        "equal_weight_long_short",
        "fixed_weights",
        "position_state",
        "calendar_event_overlay",
    ];
    ensure(
        executable.contains(&method),
        format!(
            "strategy.decision_plan.allocation.method is not executable in v2.3: {}",
            if method.is_empty() {
                "<missing>"
            } else {
                method
            }
        ),
    )?;

    let allowed: &[&str] = match request.strategy.strategy_profile_id {
        StrategyProfileId::AllocationPortfolio => &["equal_weight", "fixed_weights"],
        StrategyProfileId::RotationPortfolio => &["equal_weight", "equal_weight_long_short"],
        StrategyProfileId::PairSpreadPortfolio => &["fixed_weights"],
        StrategyProfileId::MultiLegEventPortfolio => &["calendar_event_overlay"],
        StrategyProfileId::SelectionTimingPortfolio => &["equal_weight", "position_state"],
        StrategyProfileId::CalendarEventPortfolio => &["fixed_weights", "position_state"],
    };
    ensure(
        allowed.contains(&method),
        format!(
            "strategy profile {:?} does not support allocation.method={method}",
            request.strategy.strategy_profile_id
        ),
    )
}

fn validate_timeline_target_actions(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let Some(actions) = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
    else {
        return Ok(());
    };
    let short_allowed = request
        .strategy
        .profile_contract
        .get("allow_short")
        .and_then(Value::as_bool)
        .unwrap_or(false)
        && request
            .simulation
            .risk
            .get("allow_short")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        && request.simulation.account.account_type == AccountType::Margin;

    for action in actions {
        let offset = action.get("offset_bars").and_then(Value::as_u64);
        if offset == Some(0)
            && !timeline_action_is_pre_session_known(action, request)
            && !timeline_action_has_sealed_pre_session_proof(action, request)
            && !timeline_action_is_sealed_same_session_flatten(action, request)
        {
            return Err(ConfigError::PreSessionDependencyProofInvalid(
                "data-dependent offset_bars=0 action lacks one sealed reference proof".to_string(),
            ));
        }
        if short_allowed {
            continue;
        }
        if action.get("action").and_then(Value::as_str) == Some("apply_position_decision")
            && request
                .strategy
                .decision_plan
                .allocation
                .get("short_weight")
                .and_then(Value::as_f64)
                .is_some_and(|weight| weight < 0.0)
        {
            return Err(ConfigError::NegativeTargetShortForbidden(
                "position_decision short_weight is negative".to_string(),
            ));
        }
        if action
            .get("weights")
            .and_then(Value::as_object)
            .is_some_and(|weights| {
                weights
                    .values()
                    .filter_map(Value::as_f64)
                    .any(|weight| weight < 0.0)
            })
        {
            return Err(ConfigError::NegativeTargetShortForbidden(
                "static target weights contain a negative value".to_string(),
            ));
        }
    }
    Ok(())
}

fn validate_simultaneous_signal_policy(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let Some(policy) = request
        .simulation
        .fill_model
        .get("position_policy")
        .and_then(|value| value.get("simultaneous_signal_policy"))
    else {
        return Ok(());
    };
    let policy = policy.as_str().ok_or_else(|| {
        ConfigError::InvalidEngineRequest(
            "fill_model.position_policy.simultaneous_signal_policy must be a string".to_string(),
        )
    })?;
    ensure(
        matches!(policy, "reject" | "entry_priority" | "exit_priority"),
        "fill_model.position_policy.simultaneous_signal_policy is unsupported",
    )
}

fn validate_position_decision_contract(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let decision_plan = &request.strategy.decision_plan;
    let Some(position) = decision_plan.signals.get("position_decision") else {
        return Ok(());
    };
    let position = position.as_object().ok_or_else(|| {
        ConfigError::InvalidEngineRequest("signals.position_decision must be an object".to_string())
    })?;
    let retired_direct_target_field = ["target", "weight", "field"].join("_");
    for legacy in ["entry", "exit", retired_direct_target_field.as_str()] {
        ensure(
            decision_plan.signals.get(legacy).is_none(),
            format!(
                "signals.position_decision cannot be combined with legacy route field {legacy}"
            ),
        )?;
    }
    let expected = [
        ("kind", "long_short_flat"),
        ("positive", "long"),
        ("negative", "short"),
        ("zero", "flat"),
        ("missing", "no_action"),
    ];
    ensure(
        position.len() == expected.len() + 1,
        "signals.position_decision must contain only kind, field, positive, negative, zero and missing",
    )?;
    for (field, required) in expected {
        ensure(
            position.get(field).and_then(Value::as_str) == Some(required),
            format!("signals.position_decision.{field} must be {required}"),
        )?;
    }
    let source_field = position
        .get("field")
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| {
            ConfigError::InvalidEngineRequest(
                "signals.position_decision.field is required".to_string(),
            )
        })?;
    ensure(
        decision_plan
            .computed_fields
            .iter()
            .any(|field| field.get("name").and_then(Value::as_str) == Some(source_field)),
        "signals.position_decision.field must reference one computed field",
    )?;
    ensure(
        decision_plan
            .allocation
            .get("method")
            .and_then(Value::as_str)
            == Some("position_state"),
        "signals.position_decision requires allocation.method=position_state",
    )?;
    let long_weight = decision_plan
        .allocation
        .get("long_weight")
        .and_then(Value::as_f64);
    let short_weight = decision_plan
        .allocation
        .get("short_weight")
        .and_then(Value::as_f64);
    let flat_weight = decision_plan
        .allocation
        .get("flat_weight")
        .and_then(Value::as_f64);
    ensure(
        long_weight.is_some_and(|value| value.is_finite() && value > 0.0),
        "allocation.long_weight must be positive and finite",
    )?;
    ensure(
        short_weight.is_some_and(|value| value.is_finite() && value < 0.0),
        "allocation.short_weight must be negative and finite",
    )?;
    ensure(
        flat_weight == Some(0.0),
        "allocation.flat_weight must be zero",
    )?;
    let actions = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .ok_or_else(|| {
            ConfigError::InvalidEngineRequest(
                "position_decision requires explicit fill_model.actions".to_string(),
            )
        })?;
    let same_session_actions = actions.len() == 2
        && actions[0].get("signal").and_then(Value::as_str) == Some("position_decision")
        && actions[0].get("action").and_then(Value::as_str) == Some("apply_position_decision")
        && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(0)
        && actions[0].get("price").and_then(Value::as_str) == Some("open")
        && actions[1].get("signal").and_then(Value::as_str) == Some("position_decision")
        && actions[1].get("action").and_then(Value::as_str) == Some("flatten")
        && actions[1].get("offset_bars").and_then(Value::as_u64) == Some(0)
        && actions[1].get("price").and_then(Value::as_str) == Some("close");
    let next_open_actions = actions.len() == 1
        && actions[0].get("signal").and_then(Value::as_str) == Some("position_decision")
        && actions[0].get("action").and_then(Value::as_str) == Some("apply_position_decision")
        && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(1)
        && actions[0].get("price").and_then(Value::as_str) == Some("open");
    ensure(
        same_session_actions || next_open_actions,
        "position_decision requires same-session open/close actions or one next-open apply_position_decision action",
    )?;
    Ok(())
}

fn timeline_action_is_pre_session_known(action: &Value, request: &EngineRequestV2) -> bool {
    let signal = action
        .get("signal")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if signal == "rebalance" {
        return request.strategy.decision_plan.selection == serde_json::json!({})
            && condition_is_pre_session_known(
                request.strategy.decision_plan.rebalance.get("trigger"),
            );
    }
    condition_is_pre_session_known(request.strategy.decision_plan.signals.get(signal))
}

fn condition_is_pre_session_known(condition: Option<&Value>) -> bool {
    let Some(condition) = condition else {
        return false;
    };
    for key in ["all", "any"] {
        if let Some(children) = condition.get(key).and_then(Value::as_array) {
            return !children.is_empty()
                && children
                    .iter()
                    .all(|child| condition_is_pre_session_known(Some(child)));
        }
    }
    if let Some(child) = condition.get("not") {
        return condition_is_pre_session_known(Some(child));
    }
    condition
        .get("op")
        .and_then(Value::as_str)
        .is_some_and(|op| op.starts_with("calendar.") || op.starts_with("session."))
}

fn timeline_action_has_sealed_pre_session_proof(action: &Value, request: &EngineRequestV2) -> bool {
    if action.get("price").and_then(Value::as_str) != Some("open") {
        return false;
    }
    let signal_name = action
        .get("signal")
        .and_then(Value::as_str)
        .unwrap_or_default();
    let signal_has_proof = condition_has_sealed_reference_proof(
        request.strategy.decision_plan.signals.get(signal_name),
        request,
    );
    if action.get("action").and_then(Value::as_str) == Some("apply_position_decision") {
        let Some(field_name) = request
            .strategy
            .decision_plan
            .signals
            .get(signal_name)
            .and_then(|value| value.get("field"))
            .and_then(Value::as_str)
        else {
            return false;
        };
        return field_has_sealed_reference_proof(field_name, request);
    }
    action.get("action").and_then(Value::as_str) == Some("set_target_weights") && signal_has_proof
}

fn condition_has_sealed_reference_proof(
    condition: Option<&Value>,
    request: &EngineRequestV2,
) -> bool {
    let Some(condition) = condition else {
        return false;
    };
    for key in ["all", "any"] {
        if let Some(children) = condition.get(key).and_then(Value::as_array) {
            return !children.is_empty()
                && children
                    .iter()
                    .all(|child| condition_has_sealed_reference_proof(Some(child), request));
        }
    }
    if let Some(child) = condition.get("not") {
        return condition_has_sealed_reference_proof(Some(child), request);
    }
    condition
        .get("field")
        .and_then(Value::as_str)
        .is_some_and(|field| field_has_sealed_reference_proof(field, request))
}

fn field_has_sealed_reference_proof(field_name: &str, request: &EngineRequestV2) -> bool {
    let feature_id = request
        .strategy
        .decision_plan
        .computed_fields
        .iter()
        .find(|field| field.get("name").and_then(Value::as_str) == Some(field_name))
        .and_then(|field| field.get("evaluation_domain"))
        .filter(|domain| domain.get("kind").and_then(Value::as_str) == Some("reference_stream"))
        .and_then(|domain| domain.get("feature_id"))
        .and_then(Value::as_str)
        .unwrap_or(field_name);
    request
        .data_requirements
        .external_features
        .iter()
        .any(|feature| {
            feature.feature_id == feature_id
                && feature.alignment.carry_policy == "forbidden"
                && feature.alignment.order_cutoff.comparison
                    == EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON
        })
}

fn timeline_action_is_sealed_same_session_flatten(
    action: &Value,
    request: &EngineRequestV2,
) -> bool {
    if action.get("action").and_then(Value::as_str) != Some("flatten")
        || action.get("price").and_then(Value::as_str) != Some("close")
    {
        return false;
    }
    let signal = action.get("signal").and_then(Value::as_str);
    request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
        .is_some_and(|actions| {
            actions.iter().any(|candidate| {
                candidate.get("signal").and_then(Value::as_str) == signal
                    && timeline_action_has_sealed_pre_session_proof(candidate, request)
            })
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum OperationId {
    #[serde(rename = "and")]
    And,
    #[serde(rename = "calendar.event_date")]
    CalendarEventDate,
    #[serde(rename = "calendar.session_offset_from_month_end")]
    CalendarSessionOffsetFromMonthEnd,
    #[serde(rename = "calendar.every_session")]
    CalendarEverySession,
    #[serde(rename = "calendar.first_session")]
    CalendarFirstSession,
    #[serde(rename = "calendar.last_weekday_of_month")]
    CalendarLastWeekdayOfMonth,
    #[serde(rename = "calendar.month_end")]
    CalendarMonthEnd,
    #[serde(rename = "calendar.month_in")]
    CalendarMonthIn,
    #[serde(rename = "calendar.month_start")]
    CalendarMonthStart,
    #[serde(rename = "calendar.nth_weekday_of_month")]
    CalendarNthWeekdayOfMonth,
    #[serde(rename = "calendar.quarter_end")]
    CalendarQuarterEnd,
    #[serde(rename = "calendar.quarter_start")]
    CalendarQuarterStart,
    #[serde(rename = "calendar.weekday_eq")]
    CalendarWeekdayEq,
    #[serde(rename = "calendar.year_end")]
    CalendarYearEnd,
    #[serde(rename = "calendar.year_start")]
    CalendarYearStart,
    #[serde(rename = "cross_down")]
    CrossDown,
    #[serde(rename = "cross_up")]
    CrossUp,
    #[serde(rename = "eq")]
    Eq,
    #[serde(rename = "ge")]
    Ge,
    #[serde(rename = "gt")]
    Gt,
    #[serde(rename = "indicator.atr")]
    IndicatorAtr,
    #[serde(rename = "indicator.bollinger")]
    IndicatorBollinger,
    #[serde(rename = "indicator.calendar_return")]
    IndicatorCalendarReturn,
    #[serde(rename = "indicator.ema")]
    IndicatorEma,
    #[serde(rename = "indicator.macd")]
    IndicatorMacd,
    #[serde(rename = "indicator.momentum")]
    IndicatorMomentum,
    #[serde(rename = "indicator.percentile")]
    IndicatorPercentile,
    #[serde(rename = "indicator.rsi")]
    IndicatorRsi,
    #[serde(rename = "indicator.sma")]
    IndicatorSma,
    #[serde(rename = "indicator.volatility")]
    IndicatorVolatility,
    #[serde(rename = "indicator.zscore")]
    IndicatorZscore,
    #[serde(rename = "math.abs")]
    MathAbs,
    #[serde(rename = "math.add")]
    MathAdd,
    #[serde(rename = "math.clip")]
    MathClip,
    #[serde(rename = "math.divide")]
    MathDivide,
    #[serde(rename = "math.multiply")]
    MathMultiply,
    #[serde(rename = "math.negate")]
    MathNegate,
    #[serde(rename = "math.subtract")]
    MathSubtract,
    #[serde(rename = "rolling.correlation")]
    RollingCorrelation,
    #[serde(rename = "rolling.max")]
    RollingMax,
    #[serde(rename = "rolling.median")]
    RollingMedian,
    #[serde(rename = "rolling.min")]
    RollingMin,
    #[serde(rename = "rolling.sum")]
    RollingSum,
    #[serde(rename = "transform.fill_missing")]
    TransformFillMissing,
    #[serde(rename = "transform.lag")]
    TransformLag,
    #[serde(rename = "transform.where")]
    TransformWhere,
    #[serde(rename = "cross_section.percentile")]
    CrossSectionPercentile,
    #[serde(rename = "cross_section.rank")]
    CrossSectionRank,
    #[serde(rename = "cross_section.winsorize")]
    CrossSectionWinsorize,
    #[serde(rename = "cross_section.zscore")]
    CrossSectionZscore,
    #[serde(rename = "le")]
    Le,
    #[serde(rename = "lt")]
    Lt,
    #[serde(rename = "ne")]
    Ne,
    #[serde(rename = "not")]
    Not,
    #[serde(rename = "or")]
    Or,
    #[serde(rename = "session.same_session_close")]
    SessionSameSessionClose,
    #[serde(rename = "target.change")]
    TargetChange,
    #[serde(rename = "template.cross_market_reference_signed_target")]
    TemplateCrossMarketReferenceSignedTarget,
    #[serde(rename = "template.fixed_allocation_rebalance")]
    TemplateFixedAllocationRebalance,
    #[serde(rename = "template.intraday_drop_hold")]
    TemplateIntradayDropHold,
    #[serde(rename = "template.momentum_rotation")]
    TemplateMomentumRotation,
    #[serde(rename = "template.monthly_nth_weekday_same_session")]
    TemplateMonthlyNthWeekdaySameSession,
    #[serde(rename = "template.single_asset_ma_cross")]
    TemplateSingleAssetMaCross,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg(test)]
pub(crate) struct MarketDataBundleV2 {
    pub schema_version: String,
    pub contract_id: String,
    pub bundle_id: String,
    pub content_hash: String,
    pub symbols: Vec<String>,
    pub calendar: String,
    pub timezone: String,
    pub time_range: RequestWindowV1,
    pub row_count: usize,
    pub time_column: String,
    pub execution_stream: MarketDataExecutionStreamV2,
    pub session_windows: Vec<MarketDataSessionWindowV2>,
    pub quality: MarketDataQualityV2,
    pub tables: BTreeMap<String, MarketDataTableV2>,
    pub lineage: MarketDataLineageV2,
}

#[cfg(test)]
impl MarketDataBundleV2 {
    pub fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            self.schema_version == MARKET_DATA_BUNDLE_V2_SCHEMA_VERSION,
            format!("schema_version must be {MARKET_DATA_BUNDLE_V2_SCHEMA_VERSION}"),
        )?;
        ensure(
            self.contract_id == MARKET_DATA_BUNDLE_V2_CONTRACT_ID,
            format!("contract_id must be {MARKET_DATA_BUNDLE_V2_CONTRACT_ID}"),
        )?;
        ensure(
            !self.bundle_id.trim().is_empty(),
            "bundle_id must not be empty",
        )?;
        ensure(
            is_sha256(&self.content_hash),
            "content_hash must be lowercase sha256",
        )?;
        ensure(!self.symbols.is_empty(), "symbols must not be empty")?;
        ensure(
            self.symbols.iter().collect::<BTreeSet<_>>().len() == self.symbols.len(),
            "symbols must be unique",
        )?;
        ensure(
            !self.calendar.trim().is_empty(),
            "calendar must not be empty",
        )?;
        ensure(
            !self.timezone.trim().is_empty(),
            "timezone must not be empty",
        )?;
        ensure(
            !self.time_range.start.trim().is_empty() && !self.time_range.end.trim().is_empty(),
            "time_range start and end must not be empty",
        )?;
        ensure(self.time_column == "Time", "time_column must be Time")?;
        ensure(self.row_count > 0, "row_count must be positive")?;
        self.execution_stream.validate()?;
        ensure(
            self.execution_stream.source.provider_id == self.lineage.provider,
            "execution_stream.source.provider_id must match lineage.provider",
        )?;
        self.validate_session_windows()?;

        for required in [
            "open",
            "high",
            "low",
            "close",
            "volume",
            "execution_timeline",
        ] {
            ensure(
                self.tables.contains_key(required),
                format!("tables must include {required}"),
            )?;
        }
        for (name, table) in &self.tables {
            ensure(!name.trim().is_empty(), "table name must not be empty")?;
            ensure(
                is_sha256(&table.content_hash),
                format!("table {name} content_hash must be lowercase sha256"),
            )?;
            ensure(
                table.row_count > 0,
                format!("table {name} row_count must be positive"),
            )?;
            ensure(
                !table.columns.is_empty(),
                format!("table {name} columns must not be empty"),
            )?;
            if let Some(path) = &table.path {
                ensure(
                    !path.trim().is_empty(),
                    format!("table {name} path must not be empty when present"),
                )?;
            }
        }
        for name in ["open", "high", "low", "close", "volume"] {
            let table = &self.tables[name];
            ensure(
                table.role == MarketDataRoleV2::Bars,
                format!("table {name} role must be bars"),
            )?;
            ensure(
                table.columns == self.symbols,
                format!("table {name} columns must match symbols in order"),
            )?;
            ensure(
                table.row_count == self.row_count,
                format!("table {name} row_count must match bundle row_count"),
            )?;
        }
        let timeline = &self.tables["execution_timeline"];
        ensure(
            timeline.role == MarketDataRoleV2::BarTimeline,
            "execution_timeline role must be bar_timeline",
        )?;
        ensure(
            timeline.columns
                == [
                    "external_execution_sequence",
                    "bar_open_timestamp",
                    "bar_close_timestamp",
                    "available_timestamp",
                    "session_label",
                ],
            "execution_timeline columns must match the v2 contract exactly",
        )?;
        ensure(
            timeline.row_count == self.row_count,
            "execution_timeline row_count must match bundle row_count",
        )?;
        for (name, hash) in &self.lineage.source_hashes {
            ensure(
                !name.trim().is_empty() && is_sha256(hash),
                "lineage source hashes must have non-empty names and lowercase sha256 values",
            )?;
        }
        ensure(
            self.quality
                .warnings
                .iter()
                .all(|warning| !warning.trim().is_empty()),
            "quality warnings must not contain empty values",
        )?;
        let computed_hash = self.computed_content_hash()?;
        ensure(
            self.content_hash == computed_hash,
            "content_hash does not match canonical manifest",
        )?;
        ensure(
            self.bundle_id == format!("mdb-{}", &computed_hash[..16]),
            "bundle_id does not match content_hash",
        )?;
        Ok(())
    }

    pub fn computed_content_hash(&self) -> Result<String, ConfigError> {
        let mut canonical = serde_json::to_value(self)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        let Value::Object(fields) = &mut canonical else {
            return Err(ConfigError::EngineRequestSerialization(
                "MarketDataBundle did not serialize to an object".to_string(),
            ));
        };
        fields.remove("bundle_id");
        fields.remove("content_hash");
        let Some(Value::Object(tables)) = fields.get_mut("tables") else {
            return Err(ConfigError::EngineRequestSerialization(
                "MarketDataBundle tables did not serialize to an object".to_string(),
            ));
        };
        for table in tables.values_mut() {
            let Value::Object(table_fields) = table else {
                return Err(ConfigError::EngineRequestSerialization(
                    "MarketDataBundle table did not serialize to an object".to_string(),
                ));
            };
            table_fields.remove("path");
        }
        let encoded = serde_json::to_vec(&canonical)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }

    fn validate_session_windows(&self) -> Result<(), ConfigError> {
        ensure(
            !self.session_windows.is_empty(),
            "session_windows must not be empty",
        )?;
        let mut previous_label: Option<&str> = None;
        let mut previous_close = None;
        for window in &self.session_windows {
            ensure(
                valid_session_label(&window.session_label),
                "session_window.session_label must use YYYY-MM-DD",
            )?;
            let open = crate::bar_aggregation::parse_utc_nanos(&window.open_timestamp)
                .map_err(|error| ConfigError::InvalidEngineRequest(error.to_string()))?;
            let close = crate::bar_aggregation::parse_utc_nanos(&window.close_timestamp)
                .map_err(|error| ConfigError::InvalidEngineRequest(error.to_string()))?;
            ensure(open < close, "session window open must precede close")?;
            ensure(
                previous_label.is_none_or(|label| window.session_label.as_str() > label),
                "session_windows must be unique and ordered by session_label",
            )?;
            ensure(
                previous_close.is_none_or(|prior| open >= prior),
                "session_windows must not overlap",
            )?;
            previous_label = Some(&window.session_label);
            previous_close = Some(close);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataExecutionStreamV2 {
    pub stream_id: String,
    pub role: MarketDataExecutionRoleV2,
    pub source: MarketDataExternalSourceV2,
    pub session_scope: BarSessionScopeV1,
    pub row_key_kind: MarketDataIndexKind,
    pub bar_spec: ContractBarSpecV1,
    pub timestamp_semantics: MarketDataTimestampSemanticsV2,
    pub timeline_table: String,
    pub ohlcv_tables: MarketDataOhlcvBindingsV2,
}

#[cfg(test)]
impl MarketDataExecutionStreamV2 {
    fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            valid_stream_id(&self.stream_id),
            "execution_stream.stream_id is invalid",
        )?;
        ensure(
            !self.source.provider_id.trim().is_empty(),
            "execution_stream.source.provider_id must not be empty",
        )?;
        ensure(
            self.bar_spec.step > 0,
            "execution_stream.bar_spec.step must be positive",
        )?;
        if matches!(
            self.bar_spec.unit,
            ContractBarUnitV1::Week | ContractBarUnitV1::Month
        ) {
            ensure(
                self.bar_spec.alignment == ContractBarAlignmentV1::CalendarPeriodStart,
                "weekly/monthly execution streams require calendar_period_start alignment",
            )?;
        }
        ensure(
            self.timestamp_semantics.external_execution_sequence_column
                == "external_execution_sequence"
                && self.timestamp_semantics.bar_open_time_column == "bar_open_timestamp"
                && self.timestamp_semantics.bar_close_time_column == "bar_close_timestamp"
                && self.timestamp_semantics.available_time_column == "available_timestamp"
                && self.timestamp_semantics.session_label_column == "session_label",
            "execution_stream timestamp column bindings must match the v2 contract",
        )?;
        ensure(
            self.timeline_table == "execution_timeline",
            "execution_stream.timeline_table must be execution_timeline",
        )?;
        ensure(
            self.ohlcv_tables
                == MarketDataOhlcvBindingsV2 {
                    open: "open".to_string(),
                    high: "high".to_string(),
                    low: "low".to_string(),
                    close: "close".to_string(),
                    volume: "volume".to_string(),
                },
            "execution_stream.ohlcv_tables must bind the five canonical tables",
        )
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataExecutionRoleV2 {
    Execution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataExternalSourceV2 {
    pub kind: MarketDataExternalSourceKindV2,
    pub provider_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataExternalSourceKindV2 {
    External,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataTimestampSemanticsV2 {
    pub timestamp_convention: BarTimestampConventionV1,
    pub interval_boundary: BarIntervalBoundaryV1,
    pub external_execution_sequence_column: String,
    pub bar_open_time_column: String,
    pub bar_close_time_column: String,
    pub available_time_column: String,
    pub session_label_column: String,
    pub availability_policy: BarAvailabilityPolicyV1,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataOhlcvBindingsV2 {
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
    pub volume: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataSessionWindowV2 {
    pub session_label: String,
    pub open_timestamp: String,
    pub close_timestamp: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataTableV2 {
    pub role: MarketDataRoleV2,
    pub transport: MarketDataTransportV2,
    pub path: Option<String>,
    pub content_hash: String,
    pub columns: Vec<String>,
    pub row_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataQualityV2 {
    pub missing_value_policy: MarketDataMissingValuePolicyV2,
    pub duplicate_time_policy: DuplicateTimePolicy,
    pub out_of_order_policy: MarketDataOutOfOrderPolicyV2,
    pub stale_value_policy: StaleValuePolicy,
    pub warnings: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataLineageV2 {
    pub provider: String,
    pub source_hashes: BTreeMap<String, String>,
    pub point_in_time: bool,
    pub adjustment_policy: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataRoleV2 {
    Bars,
    BarTimeline,
    Features,
    Benchmarks,
    Instruments,
    CorporateActions,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataTransportV2 {
    Parquet,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataIndexKind {
    SessionLabel,
    EventTimestamp,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionLabelPolicy {
    ExchangeLocalDate,
    UtcDate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataMissingValuePolicyV2 {
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DuplicateTimePolicy {
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarketDataOutOfOrderPolicyV2 {
    Fail,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StaleValuePolicy {
    Preserve,
    Fail,
}

fn valid_stream_id(value: &str) -> bool {
    let mut bytes = value.bytes();
    bytes.next().is_some_and(|byte| byte.is_ascii_lowercase())
        && bytes.all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
}

fn valid_pt_seconds(value: &str) -> bool {
    let Some(seconds) = value
        .strip_prefix("PT")
        .and_then(|candidate| candidate.strip_suffix('S'))
    else {
        return false;
    };
    if seconds.is_empty() {
        return false;
    }
    let mut parts = seconds.split('.');
    let whole = parts.next().unwrap_or_default();
    let fraction = parts.next();
    parts.next().is_none()
        && !whole.is_empty()
        && whole.bytes().all(|byte| byte.is_ascii_digit())
        && fraction.is_none_or(|digits| {
            !digits.is_empty() && digits.bytes().all(|byte| byte.is_ascii_digit())
        })
}

pub(crate) fn parse_external_feature_max_age_ns(value: &str) -> Result<i64, &'static str> {
    parse_external_feature_max_age_ns_typed(value).map_err(ReferenceMaxAgeDurationError::error_code)
}

fn parse_external_feature_max_age_ns_typed(
    value: &str,
) -> Result<i64, ReferenceMaxAgeDurationError> {
    let (digits, seconds_per_unit) = if let Some(days) = value
        .strip_prefix('P')
        .and_then(|candidate| candidate.strip_suffix('D'))
    {
        (days, 86_400_u64)
    } else if let Some(duration) = value.strip_prefix("PT") {
        if let Some(seconds) = duration.strip_suffix('S') {
            (seconds, 1_u64)
        } else if let Some(minutes) = duration.strip_suffix('M') {
            (minutes, 60_u64)
        } else if let Some(hours) = duration.strip_suffix('H') {
            (hours, 3_600_u64)
        } else {
            return Err(ReferenceMaxAgeDurationError::Malformed);
        }
    } else {
        return Err(ReferenceMaxAgeDurationError::Malformed);
    };
    if digits.is_empty()
        || !digits.bytes().all(|byte| byte.is_ascii_digit())
        || (digits.len() > 1 && digits.starts_with('0'))
    {
        return Err(ReferenceMaxAgeDurationError::Malformed);
    }
    let units = digits
        .parse::<u64>()
        .map_err(|_| ReferenceMaxAgeDurationError::Overflow)?;
    if units == 0 {
        return Err(ReferenceMaxAgeDurationError::Zero);
    }
    let nanoseconds = units
        .checked_mul(seconds_per_unit)
        .and_then(|seconds| seconds.checked_mul(1_000_000_000))
        .ok_or(ReferenceMaxAgeDurationError::Overflow)?;
    i64::try_from(nanoseconds).map_err(|_| ReferenceMaxAgeDurationError::Overflow)
}

#[cfg(test)]
fn valid_session_label(value: &str) -> bool {
    value.len() == 10
        && value.bytes().enumerate().all(|(index, byte)| match index {
            4 | 7 => byte == b'-',
            _ => byte.is_ascii_digit(),
        })
}

fn collect_legacy_time_field_paths(value: &Value, prefix: &str, paths: &mut Vec<String>) {
    match value {
        Value::Object(fields) => {
            for (key, item) in fields {
                let path = format!("{prefix}.{key}");
                if matches!(
                    key.as_str(),
                    "frequency" | "interval" | "calendar" | "timezone"
                ) {
                    // A typed external feature owns its source calendar and
                    // timezone.  These fields are part of the point-in-time
                    // reference contract, not retired execution-time config.
                    if !prefix.contains(".external_features[") {
                        paths.push(path);
                    }
                } else {
                    collect_legacy_time_field_paths(item, &path, paths);
                }
            }
        }
        Value::Array(items) => {
            for (index, item) in items.iter().enumerate() {
                collect_legacy_time_field_paths(item, &format!("{prefix}[{index}]"), paths);
            }
        }
        _ => {}
    }
}

fn ensure(condition: bool, message: impl Into<String>) -> Result<(), ConfigError> {
    if condition {
        Ok(())
    } else {
        Err(ConfigError::InvalidEngineRequest(message.into()))
    }
}

#[cfg(test)]
fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use super::*;

    const PROFILE_FIXTURES: &str = include_str!(
        "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    );
    const MARKET_DATA_BUNDLE_FIXTURE: &str =
        include_str!("../tests/fixtures/market-data-bundle-v2-test-only.json");

    fn fixture_requests() -> Vec<Value> {
        let payload: Value = serde_json::from_str(PROFILE_FIXTURES).unwrap();
        payload["requests"].as_array().unwrap().clone()
    }

    fn request_v2_value() -> Value {
        fixture_requests().remove(0)
    }

    #[test]
    fn engine_request_v2_direct_daily_deserializes_and_validates() {
        let request: EngineRequestV2 = serde_json::from_value(request_v2_value()).unwrap();

        request.validate().unwrap();
        assert_eq!(
            request.strategy.stream_binding.execution_stream_id,
            "execution_daily"
        );
        assert_eq!(
            request.strategy.stream_binding.decision_stream_id,
            "execution_daily"
        );
    }

    #[test]
    fn python_profile_v2_fixtures_deserialize_and_validate_in_rust() {
        let mut profiles = BTreeSet::new();
        for value in fixture_requests() {
            let request: EngineRequestV2 = serde_json::from_value(value).unwrap();
            request.validate().unwrap();
            profiles.insert(format!("{:?}", request.strategy.strategy_profile_id));
        }

        assert_eq!(profiles.len(), 6);
    }

    #[test]
    fn engine_request_v2_accepts_one_minute_execution_and_five_minute_decision() {
        let mut value = request_v2_value();
        let streams = value["data_requirements"]["bar_time"]["streams"]
            .as_array_mut()
            .unwrap();
        streams[0]["stream_id"] = serde_json::json!("execution_1m");
        streams[0]["bar_spec"]["unit"] = serde_json::json!("minute");
        streams.push(serde_json::json!({
            "stream_id": "decision_5m",
            "role": "decision",
            "source": {
                "kind": "derived",
                "parent_stream_id": "execution_1m",
                "aggregation_engine": "shared_rust",
                "empty_bar_policy": "omit",
                "partial_first_bar_policy": "omit",
                "partial_final_bar_policy": "omit"
            },
            "bar_spec": {
                "aggregation": "time",
                "step": 5,
                "unit": "minute",
                "price_type": "last",
                "alignment": "session_open"
            },
            "timestamp_semantics": {
                "timestamp_convention": "bar_close",
                "interval_boundary": "left_open_right_closed",
                "bar_open_time_column": "bar_open_timestamp",
                "bar_close_time_column": "bar_close_timestamp",
                "available_time_column": "available_timestamp",
                "session_label_column": "session_label",
                "availability_policy": "bar_close"
            }
        }));
        value["strategy"]["stream_binding"] = serde_json::json!({
            "execution_stream_id": "execution_1m",
            "decision_stream_id": "decision_5m"
        });
        for feature in value["data_requirements"]["external_features"]
            .as_array_mut()
            .unwrap()
        {
            feature["alignment"]["destination_execution_stream_id"] =
                serde_json::json!("execution_1m");
        }
        value["request_hash"] = serde_json::json!("");
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.request_hash = request.computed_hash().unwrap();

        request.validate().unwrap();
    }

    #[test]
    fn engine_request_v2_accepts_explicit_intraday_bar_close_benchmark_identity() {
        let mut value = request_v2_value();
        value["data_requirements"]["bar_time"]["streams"][0]["bar_spec"]["unit"] =
            serde_json::json!("minute");
        let feature = &mut value["data_requirements"]["external_features"][0];
        feature["bar_spec"]["unit"] = serde_json::json!("minute");
        feature["availability"] = serde_json::json!({
            "model": "provider_bar_close_plus_assumed_lag",
            "lag": "PT0S",
            "lag_semantics": "fixture_assumption_not_historical_provider_fact",
            "identity_component": "benchmark_bar_close",
            "display_value": "SPY benchmark source-bar close",
            "event_time_field": "event_timestamp",
            "available_time_field": "available_timestamp",
            "max_age": "PT1M"
        });
        value["request_hash"] = serde_json::json!("");
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.request_hash = request.computed_hash().unwrap();

        request.validate().unwrap();
    }

    #[test]
    fn unknown_operation_is_rejected_during_deserialization() {
        let mut value = request_v2_value();
        value["strategy"]["decision_plan"]["required_operations"] =
            serde_json::json!(["indicator.magic"]);
        assert!(serde_json::from_value::<EngineRequestV2>(value).is_err());
    }

    #[test]
    fn unknown_request_field_is_rejected_during_deserialization() {
        let mut value = request_v2_value();
        value["producer_family"] = serde_json::json!("daily_rank");
        assert!(serde_json::from_value::<EngineRequestV2>(value).is_err());
    }

    #[test]
    fn engine_request_v1_is_rejected_during_validation() {
        let mut value = request_v2_value();
        value["schema_version"] = serde_json::json!("engine_request.v1");
        value["contract_id"] = serde_json::json!("lo2cin4bt.engine_request.v1");
        let request: EngineRequestV2 = serde_json::from_value(value).unwrap();

        assert!(matches!(
            request.validate(),
            Err(ConfigError::InvalidEngineRequest(message))
                if message.contains("schema_version")
        ));
    }

    #[test]
    fn retired_frequency_calendar_and_timezone_are_rejected() {
        let mut value = request_v2_value();
        value["data_requirements"]["frequency"] = serde_json::json!("1D");
        value["data_requirements"]["calendar"] = serde_json::json!("XNYS");
        value["data_requirements"]["timezone"] = serde_json::json!("America/New_York");

        assert!(serde_json::from_value::<EngineRequestV2>(value).is_err());
    }

    #[test]
    fn nested_provider_config_legacy_time_fields_are_rejected() {
        let mut value = request_v2_value();
        value["data_requirements"]["provider_config"]["benchmark"]["interval"] =
            serde_json::json!("1d");
        value["request_hash"] = serde_json::json!("");
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.request_hash = request.computed_hash().unwrap();

        assert!(matches!(
            request.validate(),
            Err(ConfigError::InvalidEngineRequest(message))
                if message.contains("data_requirements.provider_config.benchmark.interval")
        ));
    }

    #[test]
    fn decision_binding_must_resolve_to_the_execution_lineage() {
        let mut value = request_v2_value();
        value["strategy"]["stream_binding"]["decision_stream_id"] = serde_json::json!("missing_5m");
        value["request_hash"] = serde_json::json!("");
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.request_hash = request.computed_hash().unwrap();

        assert!(matches!(
            request.validate(),
            Err(ConfigError::InvalidEngineRequest(message))
                if message.contains("decision_stream_id")
        ));
    }

    #[test]
    fn request_hash_detects_content_tampering() {
        let mut request: EngineRequestV2 = serde_json::from_value(request_v2_value()).unwrap();
        request.request_id.push_str("-tampered");
        assert!(matches!(
            request.validate(),
            Err(ConfigError::InvalidEngineRequest(message))
                if message.contains("request_hash")
        ));
    }

    #[test]
    fn python_market_data_bundle_fixture_deserializes_and_validates_in_rust() {
        let bundle: MarketDataBundleV2 = serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).unwrap();

        bundle.validate().unwrap();
        assert_eq!(
            bundle.content_hash,
            "28fc4b7daf3f24f1e86d5cf6882dbcc5cb861954b0714119dcca34dec3c52b86"
        );
    }

    #[test]
    fn benchmark_role_deserializes_without_joining_the_trading_universe() {
        let role: MarketDataRoleV2 = serde_json::from_str("\"benchmarks\"").unwrap();

        assert_eq!(role, MarketDataRoleV2::Benchmarks);
    }

    #[test]
    fn market_data_bundle_requires_positive_rows_and_tables() {
        let mut value: Value = serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).unwrap();
        value["row_count"] = serde_json::json!(0);
        let bundle: MarketDataBundleV2 = serde_json::from_value(value).unwrap();

        assert!(bundle.validate().is_err());
    }

    #[test]
    fn market_data_bundle_v1_shape_is_rejected_during_deserialization() {
        let mut value: Value = serde_json::from_str(MARKET_DATA_BUNDLE_FIXTURE).unwrap();
        value["schema_version"] = serde_json::json!("market_data_bundle.v1");
        value["contract_id"] = serde_json::json!("lo2cin4bt.market_data_bundle.v1");
        value["frequency"] = serde_json::json!("1D");
        value["time_semantics"] = serde_json::json!({});

        assert!(serde_json::from_value::<MarketDataBundleV2>(value).is_err());
    }
}
