use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, NaiveDate};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::runtime_route::{CashSchema, CompiledRoutePlan, RuntimeRoute, RuntimeRouteError};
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
pub const EVALUATION_POLICY_CONTRACT_VERSION: &str = "evaluation-policy.v1";
pub const REQUEST_COVERAGE_CONTRACT_VERSION: &str = "xm2c-1";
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
        self.validate_internal(false, CompiledRoutePlan::compile(self))
    }

    /// Validates the request before the sealed v3 reference proof is available.
    ///
    /// This is deliberately crate-private: V2 callers and external consumers
    /// must continue using `validate`, while only the v3 preparation path may
    /// defer an as-of offset-zero proof to the sealed runtime bundle.
    pub(crate) fn validate_v3_preparation(&self) -> Result<(), ConfigError> {
        self.validate_internal(true, CompiledRoutePlan::compile(self))
    }

    pub(crate) fn validate_v3_with_plan(&self, plan: CompiledRoutePlan) -> Result<(), ConfigError> {
        self.validate_internal(true, Ok(plan))
    }

    pub(crate) fn validate_with_plan(&self, plan: CompiledRoutePlan) -> Result<(), ConfigError> {
        self.validate_internal(false, Ok(plan))
    }

    fn validate_internal(
        &self,
        defer_asof_proof: bool,
        compiled: Result<CompiledRoutePlan, RuntimeRouteError>,
    ) -> Result<(), ConfigError> {
        // Standalone validation also serves incomplete authoring requests. Keep
        // classification errors deferred until a check actually needs a route.
        let plan = compiled.as_ref().ok().copied();
        let route = plan.map(|p| p.route);
        let cash = plan.and_then(|p| p.cash);
        if let Some(cap) = &self.simulation.cash_quantity_capability {
            let stock = &cap["stock_price_basis_policy"];
            for override_policy in cap["instrument_policies"].as_object().into_iter()
                .flat_map(|m| m.values()).filter_map(|p| p.get("stock_price_basis_policy"))
            {
                if stock["basis_asof_policy"] == "historical_cutoff"
                    || override_policy["basis_asof_policy"] == "historical_cutoff"
                {
                    ensure(override_policy == stock, "historical_cutoff requires one shared stock basis")?;
                }
            }
            if stock["basis_asof_policy"] == "historical_cutoff" {
                let data = &self.data_requirements;
                ensure(data.provider == "yfinance", "historical_cutoff requires daily yfinance stock data")?;
                let end = data.end_date.as_deref()
                    .and_then(|s| crate::strategy_compiler::instant(s).ok())
                    .filter(|t| t.time() == chrono::NaiveTime::MIN)
                    .and_then(|t| t.date_naive().pred_opt())
                    .ok_or_else(|| ConfigError::InvalidEngineRequest("historical_cutoff requires a daily end_date".into()))?;
                let score_end = self.workflow.window.as_ref()
                    .map(|w| w.end.clone()).unwrap_or_else(|| end.to_string());
                let basis = stock["basis_asof_date"].as_str().unwrap_or_default();
                ensure(basis >= score_end.as_str(), format!(
                    "basis_asof {basis} precedes score_end {score_end}: share restoration requires basis_asof >= score_end"
                ))?;
            }
        }
        let decision = &self.strategy.decision_plan;
        if decision.computed_fields.iter().any(|field| {
            field["op"].as_str().is_some_and(crate::computed_fields::cross_asset::is_cross_asset)
        }) {
            let route = compiled.as_ref()
                .map_err(|e| ConfigError::InvalidEngineRequest(format!("{e:?}")))?.route;
            crate::computed_fields::cross_asset::validate(self, route)
                .map_err(ConfigError::InvalidEngineRequest)?;
        }
        if let Some(capability) = self.simulation.cash_quantity_capability.as_ref().filter(|_| {
            matches!(cash, Some(CashSchema::Scheduled | CashSchema::StockMargin))
                && route == Some(RuntimeRoute::DailyRank)
        }) {
            ensure(
                self.simulation.fill_model["timing"] == "signal_close_for_next_bar"
                    && self.simulation.fill_model["price"] == "next_open"
                    && capability["execution_timing"]["reference_policy"] == "previous_completed_close",
                "cash ranked portfolio requires completed-close decisions and next-session open execution",
            )?;
        }
        if cash == Some(CashSchema::Scheduled) && route == Some(RuntimeRoute::ResetTimer)
        {
            crate::engine_runtime::validate_cash_reset_timer(self)
                .map_err(|err| ConfigError::InvalidEngineRequest(err.to_string()))?;
        }
        crate::execution_policy::validate(self, plan).map_err(ConfigError::InvalidEngineRequest)?;
        crate::cross_sectional::validate(self, route).map_err(ConfigError::InvalidEngineRequest)?;
        let sized = ["top_pct", "long_top_pct", "short_bottom_pct", "rounding"].iter().any(|key| decision.selection.get(key).is_some());
        let adjusted = ["adjustment_fraction", "partial_adjustment_rate", "initial_entry"].iter().any(|key| decision.rebalance.get(key).is_some());
        if sized || adjusted {
            ensure(self.simulation.perpetual_execution_spec.is_none()
                && matches!(route, Some(RuntimeRoute::DailyRank | RuntimeRoute::FixedAllocation)),
                "rank and adjustment policies require weight, cash portfolio or stock margin")?;
        }
        if adjusted {
            ensure(matches!(decision.allocation["method"].as_str(), Some("fixed_weights" | "equal_weight" | "equal_weight_long_short")) || crate::cross_sectional::active(decision),
                "partial rebalance requires fixed allocation or daily rank")?;
            crate::rebalance_policy::RebalancePolicy::from_contract(&decision.rebalance)
                .map_err(|reason| ConfigError::InvalidEngineRequest(reason.into()))?;
        }
        crate::selection::RankSizing::from_contract(
            &decision.selection, decision.allocation["method"].as_str().unwrap_or(""), None,
        ).map_err(|err| ConfigError::InvalidEngineRequest(err.to_string()))?;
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
        crate::exchange_calendar::validate_data_requirements_calendars(&self.data_requirements)
            .map_err(ConfigError::InvalidEngineRequest)?;
        let decision = &self.strategy.decision_plan;
        let has_ptd = decision.computed_fields.iter().any(|field| field["op"] == "return.period_to_date");
        let has_official_schedule = matches!(decision.rebalance["trigger"]["op"].as_str(),
            Some("calendar.month_nth_trading_day" | "calendar.weekday" | "calendar.quarter_start")) || crate::cross_sectional::active(decision);
        if has_ptd || has_official_schedule {
            let data = &self.data_requirements;
            let known_calendar = data.calendar.is_some()
                || crate::exchange_calendar::ExchangeCalendarId::from_bar_time_calendar_id(
                    &data.bar_time.session_model.calendar_id).is_some()
                || data.asset_calendars.as_ref().is_some_and(|ids| data.symbols.iter().all(|s| ids.contains_key(s)));
            ensure(known_calendar, "official session operation requires a declared exchange calendar")?;
            for field in decision.computed_fields.iter().filter(|f| f["op"] == "return.period_to_date") {
                ensure(field["source"] == "close" && matches!(field["period"].as_str(), Some("month" | "quarter" | "year")),
                    "return.period_to_date requires close and a month, quarter or year period")?;
            }
        }
        if let Some(policy) = self.data_requirements.evaluation_policy.as_ref() {
            policy.validate()?;
        }
        if let Some(coverage) = self.data_requirements.request_coverage.as_ref() {
            coverage
                .validate()
                .map_err(ConfigError::InvalidEngineRequest)?;
        }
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
        let stock_actions=self.simulation.cash_quantity_capability.as_ref()
            .map(crate::cash_quantity_contract::corporate_actions_enabled).transpose().map_err(|e|ConfigError::InvalidEngineRequest(e.to_string()))?.unwrap_or(false);
        ensure(!stock_actions || self.simulation.account.dividend_settlement_policy.is_some(),
            "stock cash requires explicit normalized dividend settlement account policy")?;
        if let Some(policy) = &self.simulation.account.idle_cash_interest_policy {
            let version = self.simulation.cash_quantity_capability.as_ref().and_then(|c| c["schema_version"].as_str());
            if !matches!(version, Some("cash_quantity_execution.v4" | "cash_quantity_execution.v5"))
                || self.simulation.venue.settlement_days != 0 || policy.rate_feature_id.trim().is_empty()
                || self.data_requirements.external_features.iter().filter(|f| f.feature_id == policy.rate_feature_id).count() != 1 {
                return Err(ConfigError::InvalidEngineRequest("idle cash requires shared settled cash and a unique rate feature".into()));
            }
        }
        let reinvestment_enabled = crate::cash_quantity_contract::reinvestment_enabled(self.simulation.account.dividend_reinvestment_policy.as_ref()).map_err(ConfigError::InvalidEngineRequest)?;
        ensure(!reinvestment_enabled || (stock_actions && self.simulation.account.account_type == AccountType::Cash && self.simulation.account.dividend_settlement_policy.as_ref().is_some_and(|policy| policy["kind"] == "simulated_after_ex_date")), "reinvestment requires cash source_required dividends and simulated settlement")?;
        ensure(stock_actions || self.simulation.account.dividend_settlement_policy.is_none(),"disabled corporate actions cannot settle dividends")?;
        if let Some(policy)=&self.simulation.account.dividend_settlement_policy {
            ensure(self.simulation.account.account_type==AccountType::Cash || (self.simulation.account.account_type==AccountType::Margin && self.simulation.cash_quantity_capability.as_ref().is_some_and(|c|c["schema_version"]=="cash_quantity_execution.v5")),"dividend settlement requires cash or explicit stock margin")?;
            crate::cash_quantity_contract::parse_dividend_settlement_policy(policy)
                .map_err(|e|ConfigError::InvalidEngineRequest(e.to_string()))?;
        }
        crate::perpetual_request_contract::validate_binding(self, route)?;
        validate_cash_quantity_binding(self)?;
        validate_instrument_terms_binding(self)?;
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
        validate_timeline_target_actions(self, defer_asof_proof)?;
        validate_simultaneous_signal_policy(self)?;
        validate_allocation_route(self)?;
        crate::engine_runtime::cash_signal::Policy::for_route(self, plan)
            .map_err(ConfigError::InvalidEngineRequest)?;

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

        let payload = self.hash_payload()?;
        let computed_hash = Self::hash_encoded(&payload)?;
        ensure(
            self.request_hash == computed_hash
                || self.request_hash == crate::strategy_compiler::hash(&payload, false),
            "request_hash does not match canonical request content",
        )
    }

    pub fn computed_hash(&self) -> Result<String, ConfigError> {
        Self::hash_encoded(&self.hash_payload()?)
    }

    fn hash_payload(&self) -> Result<Value, ConfigError> {
        let mut value = serde_json::to_value(self)
            .map_err(|error| ConfigError::EngineRequestSerialization(error.to_string()))?;
        let Value::Object(ref mut fields) = value else {
            return Err(ConfigError::EngineRequestSerialization(
                "request did not serialize to an object".to_string(),
            ));
        };
        fields.remove("request_hash");
        Ok(value)
    }

    fn hash_encoded(value: &Value) -> Result<String, ConfigError> {
        let encoded = serde_json::to_vec(value)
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[derive(Default)]
pub enum ExternalFeatureAlignmentPolicyV1 {
    #[serde(rename = "legacy_strict")]
    #[default]
    LegacyStrict,
    #[serde(rename = "asof_available.v1", alias = "asof_available_v1")]
    AsofAvailableV1,
}


pub fn is_legacy_alignment_policy(policy: &ExternalFeatureAlignmentPolicyV1) -> bool {
    matches!(policy, ExternalFeatureAlignmentPolicyV1::LegacyStrict)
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
    #[serde(default, skip_serializing_if = "is_legacy_alignment_policy")]
    pub policy_version: ExternalFeatureAlignmentPolicyV1,
    pub session_relation: String,
    pub carry_policy: String,
    pub order_cutoff: ExternalFeatureOrderCutoffV1,
    pub close_action: String,
    pub missing_destination_close: String,
}

pub(crate) fn uses_previous_source_session(relation: &str, carry: &str) -> bool {
    relation == "previous_source_session" && carry == "forbidden"
}

pub(crate) fn valid_asof_selection(relation: &str, carry: &str) -> bool {
    uses_previous_source_session(relation, carry)
        || (relation == "latest_available_at_destination_cutoff" && carry == "bounded_by_max_age")
}

impl ExternalFeatureAlignmentV1 {
    pub(crate) fn valid_asof_selection(&self) -> bool {
        valid_asof_selection(&self.session_relation, &self.carry_policy)
    }

    fn validate(
        &self,
        feature_id: &str,
        binding: &StrategyStreamBindingV1,
        session_model: &BarSessionModelV1,
    ) -> Result<(), ConfigError> {
        let alignment_policy_valid = match self.policy_version {
            ExternalFeatureAlignmentPolicyV1::LegacyStrict => {
                self.session_relation == "same_official_session_label"
                    && self.carry_policy == "forbidden"
            }
            ExternalFeatureAlignmentPolicyV1::AsofAvailableV1 => {
                self.valid_asof_selection()
            }
        };
        ensure(
            self.destination_execution_stream_id == binding.execution_stream_id
                && self.destination_calendar_id == session_model.calendar_id
                && self.destination_timezone == session_model.timezone
                && alignment_policy_valid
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EvaluationStartModeV1 {
    Prehistory,
    ColdStart,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EvaluationPolicyV1 {
    pub contract_version: String,
    pub start_mode: EvaluationStartModeV1,
}

impl EvaluationPolicyV1 {
    fn validate(&self) -> Result<(), ConfigError> {
        ensure(
            self.contract_version == EVALUATION_POLICY_CONTRACT_VERSION,
            format!(
                "data_requirements.evaluation_policy.contract_version must be {EVALUATION_POLICY_CONTRACT_VERSION}"
            ),
        )
    }
}

fn deserialize_optional_evaluation_policy<'de, D>(
    deserializer: D,
) -> Result<Option<EvaluationPolicyV1>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "evaluation_policy must not be null",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn deserialize_optional_cash_quantity_capability<'de, D>(
    deserializer: D,
) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom("capability_null"));
    }
    let mut simulation = Map::new();
    simulation.insert(
        crate::cash_quantity_contract::CAPABILITY_FIELD.to_string(),
        value.clone(),
    );
    crate::cash_quantity_contract::parse_optional_capability(&Value::Object(simulation))
        .map_err(serde::de::Error::custom)?;
    Ok(Some(value))
}

fn deserialize_optional_nonnull_string<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    match value {
        Value::String(value) => Ok(Some(value)),
        Value::Null => Err(serde::de::Error::custom(
            "starting_balance_atoms must not be null",
        )),
        _ => Err(serde::de::Error::custom(
            "starting_balance_atoms must be a string",
        )),
    }
}

fn deserialize_optional_perpetual_execution<'de, D>(
    deserializer: D,
) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    crate::perpetual_request_contract::decode(&value).map_err(serde::de::Error::custom)?;
    Ok(Some(value))
}

fn deserialize_optional_instrument_terms<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<InstrumentTermV1>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "instrument_terms must not be null",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn validate_cash_quantity_binding(request: &EngineRequestV2) -> Result<(), ConfigError> {
    if crate::perpetual_portfolio::requested(request) {
        return crate::perpetual_portfolio::request_plan(request).map(|_| ())
            .map_err(|reason| ConfigError::InvalidEngineRequest(reason.to_string()));
    }
    if crate::expiring_futures::requested(request) {
        return crate::expiring_futures::request_plan(request).map(|_| ())
            .map_err(|reason| ConfigError::InvalidEngineRequest(reason.into()));
    }
    if request.simulation.account.account_type == AccountType::UsdtPerpetual {
        return Ok(()); // The perpetual binder already verified the exact wallet.
    }
    match (
        request.simulation.cash_quantity_capability.as_ref(),
        request.simulation.account.starting_balance_atoms.as_deref(),
    ) {
        (None, None) => Ok(()),
        (None, Some(_)) => Err(ConfigError::InvalidEngineRequest(
            "starting_balance_atoms requires cash_quantity_capability".to_string(),
        )),
        (Some(_), None) => Err(ConfigError::InvalidEngineRequest(
            "cash_quantity_capability requires simulation.account.starting_balance_atoms"
                .to_string(),
        )),
        (Some(capability), Some(atoms)) => {
            let mut simulation = Map::new();
            simulation.insert(
                crate::cash_quantity_contract::CAPABILITY_FIELD.to_string(),
                capability.clone(),
            );
            let parsed = crate::cash_quantity_contract::parse_optional_capability(&Value::Object(
                simulation,
            ))
            .map_err(|error| ConfigError::InvalidEngineRequest(error.to_string()))?
            .ok_or_else(|| {
                ConfigError::InvalidEngineRequest("cash capability is absent".to_string())
            })?;
            ensure(request.simulation.perpetual_execution_spec.is_none(),"cash quantity and perpetual models are mutually exclusive")?;
            if capability["schema_version"]=="cash_quantity_execution.v5" {
                let policy=crate::stock_margin::StockMarginPolicy::parse(&capability["stock_margin_policy"]).map_err(|e|ConfigError::InvalidEngineRequest(format!("{e:?}")))?;
                ensure(request.simulation.account.account_type==AccountType::Margin && request.simulation.account.leverage_limit*(policy.initial_bps as f64)==10000.0,"stock margin account/leverage policy differs")?;
                ensure(request.simulation.fill_model["margin"]["maintenance_margin_ratio"].as_f64()==Some(policy.maintenance_bps as f64/10000.0),"stock maintenance policy differs")?;
                ensure(request.simulation.fill_model["cost"]["short_borrow_rate_annual"]==capability["stock_margin_policy"]["short_borrow_rate_annual"] && request.simulation.fill_model["cost"]["borrow_day_count"]==capability["stock_margin_policy"]["borrow_day_count"],"stock borrow cost policy differs")?;
            } else {ensure(request.simulation.account.account_type==AccountType::Cash,"cash quantity capability requires cash account")?;}
            let money_scale = parsed
                .raw
                .get("money_scale")
                .and_then(Value::as_u64)
                .and_then(|value| u32::try_from(value).ok())
                .ok_or_else(|| {
                    ConfigError::InvalidEngineRequest(
                        "cash capability money_scale is invalid".to_string(),
                    )
                })?;
            crate::cash_quantity_contract::validate_starting_balance_compatibility(
                atoms,
                money_scale,
                Some(request.simulation.account.starting_balance),
            )
            .map_err(|error| ConfigError::InvalidEngineRequest(error.to_string()))
        }
    }
}

fn validate_instrument_terms_binding(request: &EngineRequestV2) -> Result<(), ConfigError> {
    let capability_version = request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .and_then(|capability| capability.get("schema_version"))
        .and_then(Value::as_str);
    let terms = request.simulation.instrument_terms.as_ref();
    if !matches!(capability_version, Some("cash_quantity_execution.v3" | "cash_quantity_execution.v4" | "cash_quantity_execution.v5")) {
        return ensure(
            terms.is_none(),
            "simulation.instrument_terms is only valid for cash v3",
        );
    }
    let terms = terms.ok_or_else(|| {
        ConfigError::InvalidEngineRequest(
            "simulation.instrument_terms is required for cash v3".to_string(),
        )
    })?;
    ensure(
        !terms.is_empty(),
        "simulation.instrument_terms must be a non-empty array for cash v3",
    )?;
    let base_currency = request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .and_then(|capability| capability.get("base_currency"))
        .and_then(Value::as_str)
        .ok_or_else(|| {
            ConfigError::InvalidEngineRequest(
                "cash v3 capability base_currency is invalid".to_string(),
            )
        })?;
    let mut symbols = BTreeSet::new();
    for term in terms {
        ensure(
            !term.symbol.trim().is_empty(),
            "simulation.instrument_terms symbol must not be empty",
        )?;
        ensure(
            symbols.insert(term.symbol.as_str()),
            format!(
                "simulation.instrument_terms contains duplicate symbol {}",
                term.symbol
            ),
        )?;
        ensure(
            !term.instrument_id.trim().is_empty(),
            "simulation.instrument_terms instrument_id must not be empty",
        )?;
        ensure(
            term.settlement_currency.len() == 3
                && term
                    .settlement_currency
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase()),
            "simulation.instrument_terms settlement_currency must be an uppercase ISO code",
        )?;
        ensure(
            term.corporate_action_status == "none" || (
                term.corporate_action_status == "stock_basis_action_evidence"
                && request.simulation.cash_quantity_capability.as_ref().is_some_and(|capability|
                    matches!(capability["schema_version"].as_str(), Some("cash_quantity_execution.v3" | "cash_quantity_execution.v4" | "cash_quantity_execution.v5"))
                    && matches!(capability["stock_price_basis_policy"]["schema_version"].as_str(),Some("stock_basis_action_evidence.v1" | "stock_price_basis_policy.v2" | "stock_price_basis_authoring.v1" | "stock_price_basis_policy.v3" | "stock_price_basis_authoring.v2")))
            ),
            "simulation.instrument_terms corporate_action_status requires none or declared cash v3 stock evidence policy",
        )?;
        ensure(
            term.settlement_currency == base_currency,
            "cash v3 instrument settlement currencies must match capability base_currency",
        )?;
    }
    let requested_symbols = request
        .data_requirements
        .symbols
        .iter()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    ensure(
        symbols == requested_symbols,
        "simulation.instrument_terms symbols must exactly match data_requirements.symbols",
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowIdentityKindV1 {
    Instant,
    SessionDate,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WindowIdentityBoundaryV1 {
    LeftClosedRightOpen,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WindowIdentityV1 {
    pub kind: WindowIdentityKindV1,
    pub start: String,
    pub end_exclusive: String,
    pub boundary: WindowIdentityBoundaryV1,
    pub calendar_id: String,
    pub timezone: String,
    pub calendar_rules_version: String,
    pub calendar_logical_rows_hash: String,
    pub identity_hash: String,
}

impl WindowIdentityV1 {
    pub fn computed_identity_hash(&self) -> Result<String, String> {
        let mut value = serde_json::to_value(self)
            .map_err(|error| format!("window identity serialization failed: {error}"))?;
        value
            .as_object_mut()
            .ok_or_else(|| "window identity is not an object".to_string())?
            .remove("identity_hash");
        let encoded = serde_jcs::to_vec(&value)
            .map_err(|error| format!("window identity canonicalization failed: {error}"))?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.start.trim().is_empty()
            || self.end_exclusive.trim().is_empty()
            || self.calendar_id.trim().is_empty()
            || self.timezone.trim().is_empty()
            || self.calendar_rules_version.trim().is_empty()
        {
            return Err("request window identity fields must not be empty".to_string());
        }
        if !is_sha256_hex(&self.calendar_logical_rows_hash) || !is_sha256_hex(&self.identity_hash) {
            return Err("request window identity hash is invalid".to_string());
        }
        if self.boundary != WindowIdentityBoundaryV1::LeftClosedRightOpen {
            return Err("request window identity boundary is unknown".to_string());
        }
        match self.kind {
            WindowIdentityKindV1::SessionDate => {
                let start = NaiveDate::parse_from_str(&self.start, "%Y-%m-%d")
                    .map_err(|_| "request window session_date bounds are invalid".to_string())?;
                let end = NaiveDate::parse_from_str(&self.end_exclusive, "%Y-%m-%d")
                    .map_err(|_| "request window session_date bounds are invalid".to_string())?;
                if start >= end {
                    return Err("request window start must be before end_exclusive".to_string());
                }
            }
            WindowIdentityKindV1::Instant => {
                let start = DateTime::parse_from_rfc3339(&self.start)
                    .map_err(|_| "request window start must be RFC3339".to_string())?;
                let end = DateTime::parse_from_rfc3339(&self.end_exclusive)
                    .map_err(|_| "request window end_exclusive must be RFC3339".to_string())?;
                if start >= end {
                    return Err("request window start must be before end_exclusive".to_string());
                }
            }
        }
        if self.computed_identity_hash()? != self.identity_hash {
            return Err(
                "request window identity_hash does not match canonical content".to_string(),
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarIdentityV1 {
    pub calendar_id: String,
    pub timezone: String,
    pub calendar_rules_version: String,
    pub logical_rows_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MaterializedCoverageV1 {
    pub coverage_kind: String,
    pub calendar_identity: CalendarIdentityV1,
    pub requested_window_identity_hash: String,
    pub session_window_table: String,
    pub session_window_table_logical_hash: String,
    pub first_session_label: Option<String>,
    pub last_session_label: Option<String>,
    pub session_count: u64,
    pub row_count: u64,
    pub coverage_identity_hash: String,
}

impl MaterializedCoverageV1 {
    pub fn computed_identity_hash(&self) -> Result<String, String> {
        let mut value = serde_json::to_value(self)
            .map_err(|error| format!("materialized coverage serialization failed: {error}"))?;
        value
            .as_object_mut()
            .ok_or_else(|| "materialized coverage is not an object".to_string())?
            .remove("coverage_identity_hash");
        let encoded = serde_jcs::to_vec(&value)
            .map_err(|error| format!("materialized coverage canonicalization failed: {error}"))?;
        Ok(format!("{:x}", Sha256::digest(encoded)))
    }

    fn validate(&self, window: &WindowIdentityV1) -> Result<(), String> {
        if self.coverage_kind != "session_windows" {
            return Err("materialized_coverage coverage_kind is unknown".to_string());
        }
        let expected_calendar = CalendarIdentityV1 {
            calendar_id: window.calendar_id.clone(),
            timezone: window.timezone.clone(),
            calendar_rules_version: window.calendar_rules_version.clone(),
            logical_rows_hash: window.calendar_logical_rows_hash.clone(),
        };
        if self.calendar_identity != expected_calendar {
            return Err(
                "materialized_coverage calendar identity does not match request window".to_string(),
            );
        }
        if self.requested_window_identity_hash != window.identity_hash {
            return Err("materialized_coverage requested window identity mismatch".to_string());
        }
        if self.session_window_table.trim().is_empty()
            || !is_sha256_hex(&self.session_window_table_logical_hash)
            || !is_sha256_hex(&self.coverage_identity_hash)
        {
            return Err("materialized_coverage identity fields are invalid".to_string());
        }
        match self.session_count {
            0 if self.row_count == 0
                && self.first_session_label.is_none()
                && self.last_session_label.is_none() => {}
            0 => {
                return Err(
                    "materialized_coverage empty coverage must have null session labels"
                        .to_string(),
                )
            }
            _ => {
                let first = self.first_session_label.as_deref().ok_or_else(|| {
                    "materialized_coverage non-empty coverage requires session labels".to_string()
                })?;
                let last = self.last_session_label.as_deref().ok_or_else(|| {
                    "materialized_coverage non-empty coverage requires session labels".to_string()
                })?;
                let first_date = NaiveDate::parse_from_str(first, "%Y-%m-%d")
                    .map_err(|_| "materialized_coverage session labels are invalid".to_string())?;
                let last_date = NaiveDate::parse_from_str(last, "%Y-%m-%d")
                    .map_err(|_| "materialized_coverage session labels are invalid".to_string())?;
                if first_date > last_date
                    || !label_in_window(first, window)
                    || !label_in_window(last, window)
                {
                    return Err(
                        "materialized_coverage session labels exceed request window".to_string()
                    );
                }
            }
        }
        if self.computed_identity_hash()? != self.coverage_identity_hash {
            return Err(
                "materialized_coverage coverage_identity_hash does not match canonical content"
                    .to_string(),
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamRequestCoverageV1 {
    pub declared_request_window: WindowIdentityV1,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub materialized_coverage: Option<MaterializedCoverageV1>,
}

impl StreamRequestCoverageV1 {
    pub fn validate(&self) -> Result<(), String> {
        self.declared_request_window.validate()?;
        if let Some(coverage) = self.materialized_coverage.as_ref() {
            coverage.validate(&self.declared_request_window)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RequestCoverageContractV1 {
    pub contract_version: String,
    pub execution: StreamRequestCoverageV1,
    pub references: BTreeMap<String, StreamRequestCoverageV1>,
}

impl RequestCoverageContractV1 {
    pub fn validate(&self) -> Result<(), String> {
        if self.contract_version != REQUEST_COVERAGE_CONTRACT_VERSION {
            return Err(format!(
                "request_coverage contract_version must be {REQUEST_COVERAGE_CONTRACT_VERSION}"
            ));
        }
        self.execution.validate()?;
        for (feature_id, coverage) in &self.references {
            if feature_id.trim().is_empty() {
                return Err("request_coverage reference id must not be empty".to_string());
            }
            coverage.validate()?;
        }
        Ok(())
    }
}

fn deserialize_optional_request_coverage<'de, D>(
    deserializer: D,
) -> Result<Option<RequestCoverageContractV1>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "request_coverage must not be null",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value.bytes().all(|byte| byte.is_ascii_hexdigit())
        && value == value.to_ascii_lowercase()
}

fn label_in_window(label: &str, window: &WindowIdentityV1) -> bool {
    let Ok(label) = NaiveDate::parse_from_str(label, "%Y-%m-%d") else {
        return false;
    };
    match window.kind {
        WindowIdentityKindV1::SessionDate => {
            let Ok(start) = NaiveDate::parse_from_str(&window.start, "%Y-%m-%d") else {
                return false;
            };
            let Ok(end) = NaiveDate::parse_from_str(&window.end_exclusive, "%Y-%m-%d") else {
                return false;
            };
            start <= label && label < end
        }
        WindowIdentityKindV1::Instant => {
            let Some(start) = window.start.get(..10) else {
                return false;
            };
            let Some(end) = window.end_exclusive.get(..10) else {
                return false;
            };
            let Ok(start) = NaiveDate::parse_from_str(start, "%Y-%m-%d") else {
                return false;
            };
            let Ok(end) = NaiveDate::parse_from_str(end, "%Y-%m-%d") else {
                return false;
            };
            start <= label && label < end
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DataRequirementsV2 {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub panel_pit: Option<crate::panel_pit::FrozenPanel>,
    pub bundle_schema_version: String,
    pub provider: String,
    pub symbols: Vec<String>,
    pub provider_config: Value,
    pub universe_config: Value,
    pub bar_time: BarTimeContractV1,
    pub start_date: Option<String>,
    pub end_date: Option<String>,
    pub start_policy: Option<String>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_evaluation_policy"
    )]
    pub evaluation_policy: Option<EvaluationPolicyV1>,
    pub external_features: Vec<ExternalFeatureTimeV1>,
    pub benchmark: Value,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_request_coverage"
    )]
    pub request_coverage: Option<RequestCoverageContractV1>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub calendar: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub asset_calendars: Option<BTreeMap<String, String>>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub calendar_overrides: Option<BTreeMap<String, crate::exchange_calendar::CalendarOverrideV1>>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SimulationRequestV2 {
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub cost_model: Option<crate::execution_policy::CostModel>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "crate::exchange_calendar::present_value")]
    pub execution: Option<crate::execution_policy::Execution>,
    pub account: AccountRequestV1,
    pub venue: VenueRequestV1,
    pub clock: ClockRequestV1,
    pub fill_model: Value,
    pub risk: Value,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_perpetual_execution"
    )]
    pub perpetual_execution_spec: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_cash_quantity_capability"
    )]
    pub cash_quantity_capability: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_instrument_terms"
    )]
    pub instrument_terms: Option<Vec<InstrumentTermV1>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InstrumentTermV1 {
    pub symbol: String,
    pub instrument_id: String,
    pub settlement_currency: String,
    pub corporate_action_status: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountRequestV1 {
    pub base_currency: String,
    pub balance_mode: BalanceMode,
    pub starting_balance: f64,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_nonnull_string"
    )]
    pub starting_balance_atoms: Option<String>,
    pub position_mode: PositionMode,
    pub account_type: AccountType,
    pub leverage_limit: f64,
    #[serde(default,skip_serializing_if="Option::is_none",deserialize_with="deserialize_optional_dividend_settlement_policy")]
    pub dividend_settlement_policy: Option<Value>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub dividend_settlement_provenance: Option<String>,
    #[serde(default,skip_serializing_if="Option::is_none")]
    pub dividend_reinvestment_policy: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_cash_interest_policy: Option<crate::idle_cash_interest::Policy>,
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
    PortfolioWeightsV1,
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
    UsdtPerpetual,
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
    if method=="event_tranches" {
        return ensure(request.strategy.strategy_profile_id==StrategyProfileId::AllocationPortfolio && request.simulation.execution.is_some(),
            "event_tranches requires allocation_portfolio and execution.overlapping_tranches");
    }
    if crate::cross_sectional::new_method(method) {
        return ensure(request.strategy.strategy_profile_id == StrategyProfileId::RotationPortfolio,
            "cross-sectional allocation requires rotation_portfolio");
    }
    let executable = [
        "equal_weight",
        "equal_weight_long_short",
        "fixed_weights",
        "position_state",
        "calendar_event_overlay",
        "inverse_volatility",
        "fixed_expiry_breakout",
        "periodic_weights",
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

    if request.strategy.decision_plan.rebalance.get("event_window").is_some() {
        return ensure(
            request.strategy.strategy_profile_id == StrategyProfileId::CalendarEventPortfolio
                && method == "calendar_event_overlay"
                && request.strategy.decision_plan.rebalance["event_window"]["op"] == "target.event_window"
                && request.strategy.decision_plan.required_operations.contains(&OperationId::EventWindow),
            "event_window requires calendar_event_portfolio and its declared target operation".to_string(),
        );
    }
    if matches!(method,"fixed_expiry_breakout"|"periodic_weights") {
        return ensure(
            request.strategy.strategy_profile_id == StrategyProfileId::CalendarEventPortfolio
                && request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1
                && request.strategy.decision_plan.required_operations.contains(&OperationId::CalendarEverySession),
            "daily schedules require calendar.every_session and portfolio_weights_v1",
        );
    }
    if method == "inverse_volatility" {
        return ensure(
            request.strategy.strategy_profile_id == StrategyProfileId::CalendarEventPortfolio
                && request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1
                && request.strategy.decision_plan.required_operations.contains(&OperationId::CalendarMonthEnd),
            "inverse_volatility requires a monthly calendar event and portfolio_weights_v1",
        );
    }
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

fn validate_timeline_target_actions(
    request: &EngineRequestV2,
    defer_asof_proof: bool,
) -> Result<(), ConfigError> {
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
        && matches!(
            request.simulation.account.account_type,
            AccountType::Margin | AccountType::UsdtPerpetual
        );

    for action in actions {
        let offset = action.get("offset_bars").and_then(Value::as_u64);
        if offset == Some(0)
            && !(timeline_action_is_pre_session_known(action, request)
                || timeline_action_has_sealed_pre_session_proof(action, request)
                || timeline_action_is_sealed_same_session_flatten(action, request, defer_asof_proof)
                || (defer_asof_proof
                    && timeline_action_has_deferred_asof_reference_dependency(action, request)))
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
    for legacy in [
        "entry",
        "exit",
        retired_direct_target_field.as_str(),
        "target_weight",
    ] {
        ensure(
            decision_plan.signals.get(legacy).is_none(),
            format!(
                "signals.position_decision cannot be combined with legacy route field {legacy}"
            ),
        )?;
    }
    let kind = position
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default();
    ensure(
        matches!(kind, "long_short_flat" | "long_flat"),
        "signals.position_decision.kind is unsupported",
    )?;
    let long_flat = kind == "long_flat";
    let expected = [
        ("kind", kind),
        ("positive", "long"),
        ("negative", if long_flat { "flat" } else { "short" }),
        ("missing", "no_action"),
    ];
    ensure(
        position.len() == expected.len() + 2 + usize::from(position.contains_key("same_target_policy")),
        "signals.position_decision must contain only kind, field, positive, negative, zero, missing and optional same_target_policy",
    )?;
    let same_target_policy = match position.get("same_target_policy") {
        None => "reapply_target",
        Some(value) => value.as_str().ok_or_else(|| {
            ConfigError::InvalidEngineRequest(
                "signals.position_decision.same_target_policy must be a string".to_string(),
            )
        })?,
    };
    ensure(
        matches!(same_target_policy, "reapply_target" | "hold_until_change"),
        "signals.position_decision.same_target_policy is unsupported",
    )?;
    for (field, required) in expected {
        ensure(
            position.get(field).and_then(Value::as_str) == Some(required),
            format!("signals.position_decision.{field} must be {required}"),
        )?;
    }
    ensure(
        matches!(
            position.get("zero").and_then(Value::as_str),
            Some("flat" | "no_action")
        ),
        "signals.position_decision.zero must be flat or no_action",
    )?;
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
    if long_flat {
        ensure(
            decision_plan.allocation.get("short_weight").is_none(),
            "long_flat must not declare allocation.short_weight",
        )?;
    } else {
        ensure(
            short_weight.is_some_and(|value| value.is_finite() && value < 0.0),
            "allocation.short_weight must be negative and finite",
        )?;
    }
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
    let preopen_persistent_actions = actions.len() == 1
        && actions[0].get("signal").and_then(Value::as_str) == Some("position_decision")
        && actions[0].get("action").and_then(Value::as_str) == Some("apply_position_decision")
        && actions[0].get("offset_bars").and_then(Value::as_u64) == Some(0)
        && actions[0].get("price").and_then(Value::as_str) == Some("open")
        && (timeline_action_has_sealed_pre_session_proof(&actions[0], request)
            || timeline_action_has_deferred_asof_reference_dependency(&actions[0], request));
    if let Some(capability) = &request.simulation.cash_quantity_capability {
        ensure(capability.get("schema_version").and_then(Value::as_str) == Some("cash_quantity_execution.v3")
            && long_flat && same_target_policy == "hold_until_change" && next_open_actions
            && long_weight == Some(1.0)
            || (capability["schema_version"]=="cash_quantity_execution.v5" && same_session_actions && request.simulation.account.account_type==AccountType::Margin),
            "cash position_decision requires v3 long_flat, hold_until_change, next-open and long_weight=1")?;
    }
    ensure(
        same_session_actions || next_open_actions || preopen_persistent_actions,
        "position_decision requires same-session open/close actions or one next-open apply_position_decision action",
    )?;
    ensure(
        same_target_policy != "hold_until_change" || next_open_actions || preopen_persistent_actions,
        "signals.position_decision.same_target_policy=hold_until_change requires next-open actions",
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
    if condition.get("left").is_some() || condition.get("right").is_some() {
        return false;
    }
    let left = condition.get("field").and_then(Value::as_str)
        .is_some_and(|field| field_has_sealed_reference_proof(field, request));
    let right = condition.get("right_field").is_none_or(|value| value.as_str()
        .is_some_and(|field| field_has_sealed_reference_proof(field, request)));
    let constant = condition.get("value").is_none_or(|value| value.is_number()
        || value.as_object().is_some_and(|object| object.len() == 1 && object.get("param_ref").is_some_and(Value::is_string)));
    left && right && constant
}

pub(crate) fn timeline_action_has_deferred_asof_reference_dependency(
    action: &Value,
    request: &EngineRequestV2,
) -> bool {
    if action.get("price").and_then(Value::as_str) != Some("open") {
        return false;
    }
    let signal_name = action
        .get("signal")
        .and_then(Value::as_str)
        .unwrap_or_default();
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
        return field_has_deferred_asof_reference_dependency(field_name, request);
    }
    action.get("action").and_then(Value::as_str) == Some("set_target_weights")
        && condition_has_deferred_asof_reference_dependency(
            request.strategy.decision_plan.signals.get(signal_name),
            request,
        )
}

fn condition_has_deferred_asof_reference_dependency(
    condition: Option<&Value>,
    request: &EngineRequestV2,
) -> bool {
    let Some(condition) = condition else {
        return false;
    };
    for key in ["all", "any"] {
        if let Some(children) = condition.get(key).and_then(Value::as_array) {
            return !children.is_empty()
                && children.iter().all(|child| {
                    condition_has_deferred_asof_reference_dependency(Some(child), request)
                });
        }
    }
    if let Some(child) = condition.get("not") {
        return condition_has_deferred_asof_reference_dependency(Some(child), request);
    }
    if condition.get("left").is_some() || condition.get("right").is_some() {
        return false;
    }
    let left = condition.get("field").and_then(Value::as_str)
        .is_some_and(|field| field_has_deferred_asof_reference_dependency(field, request));
    let right = condition.get("right_field").is_none_or(|value| value.as_str()
        .is_some_and(|field| field_has_deferred_asof_reference_dependency(field, request)));
    let constant = condition.get("value").is_none_or(|value| value.is_number()
        || value.as_object().is_some_and(|object| object.len() == 1 && object.get("param_ref").is_some_and(Value::is_string)));
    left && right && constant
}

fn field_has_deferred_asof_reference_dependency(
    field_name: &str,
    request: &EngineRequestV2,
) -> bool {
    let Some(feature_id) = request
        .strategy
        .decision_plan
        .computed_fields
        .iter()
        .find(|field| field.get("name").and_then(Value::as_str) == Some(field_name))
        .and_then(|field| field.get("evaluation_domain"))
        .filter(|domain| domain.get("kind").and_then(Value::as_str) == Some("reference_stream"))
        .and_then(|domain| domain.get("feature_id"))
        .and_then(Value::as_str) else { return false; };
    request
        .data_requirements
        .external_features
        .iter()
        .any(|feature| {
            feature.feature_id == feature_id
                && matches!(
                    feature.alignment.policy_version,
                    ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
                )
                && feature.alignment.valid_asof_selection()
                && feature.alignment.order_cutoff.comparison
                    == EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON
        })
}

pub(crate) fn v3_deferred_reference_dependency_fields(
    request: &EngineRequestV2,
) -> BTreeSet<String> {
    let mut fields = BTreeSet::new();
    let Some(actions) = request
        .simulation
        .fill_model
        .get("actions")
        .and_then(Value::as_array)
    else {
        return fields;
    };
    for action in actions {
        if action.get("offset_bars").and_then(Value::as_u64) != Some(0)
            || !timeline_action_has_deferred_asof_reference_dependency(action, request)
        {
            continue;
        }
        let signal_name = action
            .get("signal")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if action.get("action").and_then(Value::as_str) == Some("apply_position_decision") {
            if let Some(field) = request
                .strategy
                .decision_plan
                .signals
                .get(signal_name)
                .and_then(|value| value.get("field"))
                .and_then(Value::as_str)
            {
                fields.insert(field.to_string());
            }
        } else if let Some(condition) = request.strategy.decision_plan.signals.get(signal_name) {
            collect_deferred_condition_fields(condition, request, &mut fields);
        }
    }
    fields
}

fn collect_deferred_condition_fields(
    condition: &Value,
    request: &EngineRequestV2,
    fields: &mut BTreeSet<String>,
) {
    if let Some(children) = condition.get("all").and_then(Value::as_array) {
        for child in children {
            collect_deferred_condition_fields(child, request, fields);
        }
    }
    if let Some(children) = condition.get("any").and_then(Value::as_array) {
        for child in children {
            collect_deferred_condition_fields(child, request, fields);
        }
    }
    if let Some(child) = condition.get("not") {
        collect_deferred_condition_fields(child, request, fields);
    }
    for key in ["field", "right_field"] {
        if let Some(field) = condition.get(key).and_then(Value::as_str) {
            if field_has_deferred_asof_reference_dependency(field, request) {
                fields.insert(field.to_string());
            }
        }
    }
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
    defer_asof_proof: bool,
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
                    && (timeline_action_has_sealed_pre_session_proof(candidate, request)
                        || (defer_asof_proof
                            && timeline_action_has_deferred_asof_reference_dependency(
                                candidate, request,
                            )))
            })
        })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum OperationId {
    #[serde(rename = "data.panel_pit")]
    PanelPit,
    #[serde(rename = "execution.overlapping_tranches")]
    OverlappingTranches,
    #[serde(rename = "cost_model.liquidity_impact")]
    LiquidityImpact,
    #[serde(rename = "rebalance.partial_adjustment_rate")]
    PartialAdjustmentRate,
    #[serde(rename = "selection.reference_subset")]
    ReferenceSubset,
    #[serde(rename = "selection.second_rank")]
    SecondRank,
    #[serde(rename = "allocation.market_cap")]
    MarketCap,
    #[serde(rename = "allocation.score_proportional")]
    ScoreProportional,
    #[serde(rename = "allocation.capped_inverse_volatility")]
    CappedInverseVolatility,
    #[serde(rename = "allocation.ledoit_wolf_max_sharpe")]
    LedoitWolfMaxSharpe,
    #[serde(rename = "position.hold_sessions")]
    HoldSessions,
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
    #[serde(rename = "calendar.month_nth_trading_day")]
    CalendarMonthNthTradingDay,
    #[serde(rename = "calendar.weekday")]
    CalendarWeekday,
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
    #[serde(rename = "return.period_to_date")]
    ReturnPeriodToDate,
    #[serde(rename = "indicator.calendar_return")]
    IndicatorCalendarReturn,
    #[serde(rename = "indicator.ema")]
    IndicatorEma,
    #[serde(rename = "indicator.formula")]
    IndicatorFormula,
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
    #[serde(rename = "cross_asset.ratio")]
    CrossAssetRatio,
    #[serde(rename = "cross_asset.spread")]
    CrossAssetSpread,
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
    #[serde(rename = "target.event_window")]
    EventWindow,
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

fn deserialize_optional_dividend_settlement_policy<'de,D:serde::Deserializer<'de>>(deserializer:D)->Result<Option<Value>,D::Error> {
    let value=Value::deserialize(deserializer)?;
    crate::cash_quantity_contract::parse_dividend_settlement_policy(&value).map_err(serde::de::Error::custom)?;
    Ok(Some(value))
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
    fn month_end_calendar_request_fields_validate_and_preserve_the_wire_hash() {
        let mut value = request_v2_value();
        let legacy: EngineRequestV2 = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(legacy.computed_hash().unwrap(), legacy.request_hash);
        let serialized = serde_json::to_value(&legacy).unwrap();
        for field in ["calendar", "asset_calendars", "calendar_overrides"] {
            assert!(serialized["data_requirements"].get(field).is_none());
        }

        let symbol = value["data_requirements"]["symbols"][0].as_str().unwrap().to_owned();
        value["data_requirements"]["calendar"] = serde_json::json!("CRYPTO_24_7");
        value["data_requirements"]["asset_calendars"] = serde_json::json!({&symbol: "XHKG"});
        value["data_requirements"]["calendar_overrides"] = serde_json::json!({
            "XHKG": {"extra_holidays": ["2024-09-30"]},
            &symbol: {"extra_holidays": [], "extra_trading_days": ["2024-09-30"]},
        });
        let request: EngineRequestV2 = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(&request).unwrap()["data_requirements"], value["data_requirements"]);
        let calendars = crate::exchange_calendar::resolve_asset_calendars(&request.data_requirements).unwrap();
        let date = crate::exchange_calendar::parse_strict_iso_date("2024-09-30").unwrap();
        assert_eq!(calendars[0].id().as_str(), "XHKG");
        assert!(calendars[0].is_trading_day(date));

        let mut request = request;
        request.request_hash = request.computed_hash().unwrap();
        request.validate().unwrap();
    }

    #[test]
    fn month_end_calendar_request_rejects_invalid_fields() {
        for (field, invalid, message) in [
            ("calendar", serde_json::json!("NYSE"), "unsupported exchange calendar"),
            ("asset_calendars", serde_json::json!({"NOT_IN_UNIVERSE": "XNYS"}), "unknown symbol"),
            ("calendar_overrides", serde_json::json!({"XHKG": {"extra_holidays": ["2024-2-29"]}}), "invalid date"),
        ] {
            let mut value = request_v2_value();
            value["data_requirements"][field] = invalid;
            let request: EngineRequestV2 = serde_json::from_value(value).unwrap();
            let error = request.validate().unwrap_err();
            assert!(error.to_string().contains(message), "{error}");
        }
        for field in ["calendar", "asset_calendars", "calendar_overrides"] {
            let mut value = request_v2_value();
            value["data_requirements"][field] = Value::Null;
            assert!(serde_json::from_value::<EngineRequestV2>(value).is_err());
        }
    }

    #[test]
    fn asof_preopen_proves_both_reference_operands_and_rejects_execution_rhs() {
        let mut value = fixture_requests().into_iter().find(|v| v["data_requirements"]["external_features"].as_array().is_some_and(|a| !a.is_empty())).unwrap();
        let feature = value["data_requirements"]["external_features"][0]["feature_id"].as_str().unwrap().to_string();
        value["data_requirements"]["external_features"][0]["alignment"]["policy_version"] = serde_json::json!("asof_available.v1");
        value["data_requirements"]["external_features"][0]["alignment"]["carry_policy"] = serde_json::json!("bounded_by_max_age");
        value["data_requirements"]["external_features"][0]["alignment"]["session_relation"] = serde_json::json!("latest_available_at_destination_cutoff");
        value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
            {"name":"left_ref","op":"math.multiply","source":feature,"value":1,"evaluation_domain":{"kind":"reference_stream","feature_id":feature}},
            {"name":"right_ref","op":"math.multiply","source":feature,"value":1,"evaluation_domain":{"kind":"reference_stream","feature_id":feature}}
        ]);
        value["strategy"]["decision_plan"]["signals"] = serde_json::json!({"entry":{"field":"left_ref","op":"gt","right_field":"right_ref"}});
        value["simulation"]["fill_model"]["actions"] = serde_json::json!([{"signal":"entry","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SPY":1}}]);
        let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        let action = &request.simulation.fill_model["actions"][0];
        assert!(timeline_action_has_deferred_asof_reference_dependency(action, &request));
        let fields = v3_deferred_reference_dependency_fields(&request);
        assert_eq!(fields, BTreeSet::from(["left_ref".to_string(),"right_ref".to_string()]));
        request.strategy.decision_plan.signals["entry"]["right_field"] = serde_json::json!("close");
        let action = &request.simulation.fill_model["actions"][0];
        assert!(!timeline_action_has_deferred_asof_reference_dependency(action, &request));
    }

    #[test]
    fn r1_stock_policy_versions_bind_declared_instrument_terms() {
        let mut request: EngineRequestV2 = serde_json::from_value(request_v2_value()).unwrap();
        request.simulation.instrument_terms = Some(request.data_requirements.symbols.iter().map(|symbol|
            InstrumentTermV1 { symbol: symbol.clone(), instrument_id: symbol.clone(), settlement_currency: "USD".into(), corporate_action_status: "stock_basis_action_evidence".into() }
        ).collect());
        for version in ["stock_price_basis_policy.v2", "stock_price_basis_policy.v3", "stock_price_basis_authoring.v1", "stock_price_basis_authoring.v2"] {
            request.simulation.cash_quantity_capability = Some(serde_json::json!({"schema_version":"cash_quantity_execution.v4", "base_currency":"USD", "stock_price_basis_policy":{"schema_version":version}}));
            validate_instrument_terms_binding(&request).unwrap();
        }
        request.simulation.cash_quantity_capability.as_mut().unwrap()["stock_price_basis_policy"]["schema_version"] = serde_json::json!("unknown");
        assert!(validate_instrument_terms_binding(&request).is_err());
    }

    fn signed_position_request() -> EngineRequestV2 {
        let mut value = request_v2_value();
        value["strategy"]["decision_plan"]["computed_fields"] = serde_json::json!([
            {"name": "close_minus_sma_50", "op": "math.subtract", "inputs": ["close", "sma_50"]}
        ]);
        value["strategy"]["decision_plan"]["signals"] = serde_json::json!({
            "position_decision": {
                "kind": "long_short_flat",
                "field": "close_minus_sma_50",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            }
        });
        value["strategy"]["decision_plan"]["allocation"] = serde_json::json!({
            "method": "position_state",
            "long_weight": 1.0,
            "short_weight": -1.0,
            "flat_weight": 0.0
        });
        value["simulation"]["fill_model"]["actions"] = serde_json::json!([
            {
                "signal": "position_decision",
                "offset_bars": 1,
                "price": "open",
                "action": "apply_position_decision"
            }
        ]);
        serde_json::from_value(value).unwrap()
    }

    #[test]
    fn signed_position_rejects_all_legacy_signal_routes() {
        for legacy in ["entry", "exit", "target_weight_field", "target_weight"] {
            let mut request = signed_position_request();
            request.strategy.decision_plan.signals[legacy] = serde_json::json!(1.0);

            assert!(
                matches!(
                    validate_position_decision_contract(&request),
                    Err(ConfigError::InvalidEngineRequest(message))
                        if message == format!(
                            "signals.position_decision cannot be combined with legacy route field {legacy}"
                        )
                ),
                "legacy signal route {legacy} was not rejected"
            );
        }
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
    fn absent_additive_policy_and_coverage_preserve_legacy_shape_and_hash() {
        let value = request_v2_value();
        let request: EngineRequestV2 = serde_json::from_value(value).unwrap();
        request.validate().unwrap();

        let serialized = serde_json::to_value(&request).unwrap();
        let data = serialized["data_requirements"].as_object().unwrap();
        assert!(!data.contains_key("evaluation_policy"));
        assert!(!data.contains_key("request_coverage"));
        assert_eq!(request.computed_hash().unwrap(), request.request_hash);
    }

    #[test]
    fn evaluation_policy_is_typed_and_rejects_null_unknown_or_missing_fields() {
        let mut valid = request_v2_value();
        valid["data_requirements"]["evaluation_policy"] = serde_json::json!({
            "contract_version": EVALUATION_POLICY_CONTRACT_VERSION,
            "start_mode": "prehistory"
        });
        let mut request: EngineRequestV2 = serde_json::from_value(valid).unwrap();
        request.request_hash = request.computed_hash().unwrap();
        request.validate().unwrap();
        assert_eq!(
            request.data_requirements.evaluation_policy,
            Some(EvaluationPolicyV1 {
                contract_version: EVALUATION_POLICY_CONTRACT_VERSION.to_string(),
                start_mode: EvaluationStartModeV1::Prehistory,
            })
        );

        let mut null_policy = request_v2_value();
        null_policy["data_requirements"]["evaluation_policy"] = Value::Null;
        assert!(serde_json::from_value::<EngineRequestV2>(null_policy).is_err());

        let mut unknown_policy = request_v2_value();
        unknown_policy["data_requirements"]["evaluation_policy"] = serde_json::json!({
            "contract_version": EVALUATION_POLICY_CONTRACT_VERSION,
            "start_mode": "cold_start",
            "unknown": true
        });
        assert!(serde_json::from_value::<EngineRequestV2>(unknown_policy).is_err());

        let mut missing_mode = request_v2_value();
        missing_mode["data_requirements"]["evaluation_policy"] = serde_json::json!({
            "contract_version": EVALUATION_POLICY_CONTRACT_VERSION
        });
        assert!(serde_json::from_value::<EngineRequestV2>(missing_mode).is_err());
    }

    #[test]
    fn request_coverage_optional_field_rejects_null_and_preserves_absence() {
        let request: EngineRequestV2 = serde_json::from_value(request_v2_value()).unwrap();
        let serialized = serde_json::to_value(&request).unwrap();
        assert!(!serialized["data_requirements"]
            .as_object()
            .unwrap()
            .contains_key("request_coverage"));

        let mut null_coverage = request_v2_value();
        null_coverage["data_requirements"]["request_coverage"] = Value::Null;
        assert!(serde_json::from_value::<EngineRequestV2>(null_coverage).is_err());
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
