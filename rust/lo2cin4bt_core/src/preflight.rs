//! Data-independent admission and request-to-seal identity for native execution.
use crate::strategy_sources::AdmissionIntent;
use crate::config::ConfigError;
use crate::engine_request::{BalanceMode, EngineRequestV2};
use crate::market_data_kernel::{MarketDataBundleV3, MarketDataBundleV3ReplayInput};
use crate::runtime_market_data_view::{validate_v3_reference_identity_binding, RuntimeMarketDataBundle};
use crate::runtime_route::{CashSchema, CompiledRoutePlan, RuntimeRoute, RuntimeRouteError};
mod capabilities;
mod sealed_bundle_reuse;
pub(crate) use sealed_bundle_reuse::SealedBundleReuse;
pub(crate) use capabilities::strategy_capabilities;
mod terms;
#[cfg(test)]
mod tests;
use capabilities::Options;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub const RULES_VERSION: &str = "engine_preflight.v1";

#[derive(Debug, Serialize)]
pub struct Diagnostic {
    pub code: &'static str,
    pub field_path: String,
    pub message: String,
}

impl Diagnostic {
    fn new(code: &'static str, path: &str, message: impl ToString) -> Self {
        Self {
            code,
            field_path: path.into(),
            message: message.to_string(),
        }
    }
}

impl From<crate::engine_runtime::weight_schedule::ScheduleError> for Diagnostic {
    fn from(error: crate::engine_runtime::weight_schedule::ScheduleError) -> Self {
        use crate::engine_runtime::weight_schedule::ScheduleError;
        let allocation = "strategy.decision_plan.allocation";
        let (code, path) = match &error {
            ScheduleError::Unsupported(_) => ("invalid_weight_parameter", "workflow.parameter_domains"),
            ScheduleError::Daily(_) => ("invalid_daily_schedule", allocation),
            ScheduleError::InputBinding => ("invalid_input_binding", "data.daily_inputs"),
            ScheduleError::InverseVolatility(_) => ("invalid_inverse_volatility", allocation),
            ScheduleError::OpeningAllocation => ("invalid_weight_account", "strategy.decision_plan.rebalance"),
            ScheduleError::EventWindow(_) => (
                "invalid_event_window",
                "strategy.decision_plan.rebalance.event_window.target",
            ),
        };
        Self::new(code, path, error)
    }
}

#[derive(Debug, Serialize)]
pub struct ValidatedPlan {
    pub rules_version: &'static str,
    pub request_digest: String,
    #[serde(rename = "route")]
    pub compiled: CompiledRoutePlan,
    pub required_evidence: Vec<String>,
    pub capability_summary: Value,
    pub plan_hash: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PrepareInput {
    request: Value,
    rules_version: String,
    #[serde(default)]
    options: Options,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BindInput {
    request: Value,
    rules_version: String,
    #[serde(default)]
    options: Options,
    plan_hash: String,
    sealed_manifest: Value,
    bundle_root: String,
}

fn classify(request: &EngineRequestV2, cash: Option<CashSchema>) -> Result<CompiledRoutePlan, Diagnostic> {
    CompiledRoutePlan::resolve(request, cash).map_err(|error| match error {
        RuntimeRouteError::Ambiguous(message) => {
            Diagnostic::new("ambiguous_runtime_route", "strategy.decision_plan", message)
        }
        RuntimeRouteError::Unsupported(message) => Diagnostic::new(
            "unsupported_runtime_route",
            "strategy.decision_plan",
            message,
        ),
    })
}

fn validate_computed_domains(request: &EngineRequestV2) -> Result<(), Diagnostic> {
    use std::collections::{BTreeMap, BTreeSet};
    let features: BTreeSet<_> = request
        .data_requirements
        .external_features
        .iter()
        .map(|f| f.feature_id.as_str())
        .collect();
    let fields = &request.strategy.decision_plan.computed_fields;
    let mut domains = BTreeMap::new();
    let invalid = |i: usize, key: &str, msg: &str| {
        Diagnostic::new(
            "invalid_computed_field_domain",
            &format!("strategy.decision_plan.computed_fields[{i}].{key}"),
            msg,
        )
    };
    for (i, field) in fields.iter().enumerate() {
        let name = field["name"]
            .as_str()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| invalid(i, "name", "a computed field needs a nonempty name"))?;
        let domain = field
            .get("evaluation_domain")
            .filter(|v| !v.is_null())
            .map(|v| {
                serde_json::from_value::<crate::computed_fields::ComputedFieldEvaluationDomain>(
                    v.clone(),
                )
            })
            .transpose()
            .map_err(|e| invalid(i, "evaluation_domain", &e.to_string()))?;
        if domain
            .as_ref()
            .is_some_and(|d| !features.contains(d.feature_id()))
        {
            return Err(invalid(
                i,
                "evaluation_domain",
                "evaluation domain refers to an undeclared external feature",
            ));
        }
        if domains.insert(name, domain).is_some() {
            return Err(invalid(i, "name", "computed field names must be unique"));
        }
    }
    for (i, field) in fields.iter().enumerate() {
        let name = field["name"].as_str().unwrap_or_default().trim();
        let domain = domains[name].as_ref().map(|d| d.feature_id());
        for key in [
            "source",
            "right_source",
            "true_source",
            "false_source",
            "high_source",
            "high",
            "low_source",
            "low",
            "close_source",
        ] {
            if let Some(source) = field[key].as_str().map(str::trim).filter(|s| !s.is_empty()) {
                let source_domain = match domains.get(source) {
                    Some(d) => d.as_ref().map(|d| d.feature_id()),
                    None => features.get(source).copied(),
                };
                if domain != source_domain {
                    return Err(invalid(
                        i,
                        key,
                        "computed field and its input must share the same evaluation_domain",
                    ));
                }
            }
        }
    }
    Ok(())
}

fn prepare(
    request: &EngineRequestV2,
    version: &str,
    capabilities::CapabilitySummary { value: summary, cash }: capabilities::CapabilitySummary,
    admission_intent: AdmissionIntent,
) -> Result<ValidatedPlan, Diagnostic> {
    SealedBundleReuse::parse(&request.data_requirements.provider_config)?;
    if version != RULES_VERSION {
        return Err(Diagnostic::new(
            "stale_rules_version",
            "rules_version",
            "unsupported preflight rules version",
        ));
    }
    if admission_intent == AdmissionIntent::NewRun && request.simulation.account.balance_mode == BalanceMode::NormalizedEquity {
        return Err(Diagnostic::new("normalized_equity_new_run_retired", "simulation.account.balance_mode",
            "Choose an explicit cash, margin or perpetual account contract for new strategy runs"));
    }
    let compiled = classify(request, cash)?;
    let receipts = crate::timeline::weight_replay::period(&request.outputs.requested["weight_receipts"])
        .map_err(|e|Diagnostic::new("invalid_weight_receipts","outputs.weight_receipts",e))?;
    if receipts.is_some() && request.simulation.account.balance_mode != BalanceMode::PortfolioWeightsV1 {
        return Err(Diagnostic::new("invalid_weight_receipts","outputs.weight_receipts",
            "Restart receipts require the portfolio_weights_v1 account"));
    }
    if request.simulation.account.balance_mode == BalanceMode::PortfolioWeightsV1 {
        use crate::engine_request::{AccountType, PositionMode};
        let bound = crate::engine_runtime::weight_schedule::bind(request, true)
            .map_err(|e| Diagnostic::new("invalid_weight_parameter", "workflow.parameter_domains", e))?;
        let request = bound.as_ref();
        let sim = &request.simulation;
        let account = &sim.account;
        let model = &request.data_requirements.bar_time.price_model;
        let (basis, policy) = crate::engine_runtime::weight_schedule::lower(request)?.price_model();
        if account.account_type != AccountType::Cash || account.leverage_limit != 1.0
            || account.position_mode != PositionMode::Netting || account.starting_balance_atoms.is_some()
            || account.dividend_settlement_policy.is_some() || account.idle_cash_interest_policy.is_some()
            || account.dividend_reinvestment_policy.as_ref().is_some_and(|p|p["mode"]!="none")
            || sim.risk["allow_short"] != false || sim.risk["max_gross_exposure"].as_f64() != Some(1.0)
            || sim.cash_quantity_capability.is_some() || sim.perpetual_execution_spec.is_some()
            || sim.instrument_terms.is_some() || compiled.route != RuntimeRoute::CalendarOverlay
            || model.price_basis != basis || model.corporate_action_policy != policy
        {
            return Err(Diagnostic::new("invalid_weight_account","simulation.account.balance_mode",
                "portfolio_weights_v1 requires unleveraged long-only cash, matching price basis, and explicit scheduled allocation with no separate settlement"));
        }
    }
    if let Some(digest) = binance_contract_spec_digest(request)? {
        crate::binance_market_data_ingress::contract_spec::verify_local(digest, &request.data_requirements.symbols)
            .map_err(|e| Diagnostic::new("binance_archived_contract_spec_invalid",
                "data_requirements.provider_config.provider_options.archived_contract_spec_sha256", e))?;
    }
    let futures = crate::expiring_futures::request_plan(request)
        .map_err(|e| Diagnostic::new("invalid_expiring_futures", "strategy.decision_plan.allocation.expiring_futures", e))?;
    let multivenue = crate::perpetual_portfolio::request_plan(request)
        .map_err(|e|Diagnostic::new("invalid_multivenue_perpetual","strategy.decision_plan.allocation.multivenue_perpetual",e))?;
    validate_computed_domains(request)?;
    let decision = &request.strategy.decision_plan;
    if request.strategy.strategy_profile_id
        == crate::config::StrategyProfileId::SelectionTimingPortfolio
        && decision
            .required_actions
            .contains(&crate::engine_request::TimelineActionId::SetTargetWeights)
    {
        let binding = &request.strategy.stream_binding;
        if request.workflow.workflow_id != crate::config::WorkflowId::SingleBacktest
            || request.workflow.run_scope != crate::engine_request::RunScopeId::Single
        {
            return Err(Diagnostic::new(
                "execution_capability_unsupported_route",
                "workflow",
                "preopen reference target actions require a single backtest",
            ));
        }
        if request.simulation.account.balance_mode != BalanceMode::NormalizedEquity
            || request.simulation.perpetual_execution_spec.is_some()
            || request.simulation.cash_quantity_capability.is_some()
            || binding.execution_stream_id != binding.decision_stream_id
            || !crate::engine_runtime::supports_preopen_reference_actions(request)
        {
            return Err(Diagnostic::new("execution_capability_unsupported_route", "simulation.fill_model.actions",
                "preopen reference signals require one normalized-equity asset and exact entry/exit targets"));
        }
    }
    // Weight schedules have already lowered and checked their bound window.
    if request.simulation.account.balance_mode != BalanceMode::PortfolioWeightsV1
        && decision.rebalance.get("event_window").is_some()
    {
        crate::engine_runtime::validate_window_contract(request).map_err(|error| {
            Diagnostic::new(
                "invalid_event_window",
                "strategy.decision_plan.rebalance.event_window.target",
                error,
            )
        })?;
    }
    let sim = &request.simulation;
    for (i, field) in decision.computed_fields.iter().enumerate() {
        if let Some(smoothing) = field.get("smoothing") {
            if field["op"] != "indicator.rsi"
                || !matches!(smoothing.as_str(), Some("simple" | "wilder"))
            {
                return Err(Diagnostic::new(
                    "invalid_rank_or_rebalance_policy",
                    &format!("strategy.decision_plan.computed_fields[{i}].smoothing"),
                    "smoothing requires indicator.rsi and simple or wilder",
                ));
            }
        }
    }
    request
        .validate_v3_with_plan(compiled)
        .map_err(|error| {
            let code = match &error {
                ConfigError::InvalidEngineRequest(message)
                    if message == "request_hash does not match canonical request content" =>
                {
                    "sealed_execution_identity_mismatch"
                }
                _ => error.error_code(),
            };
            Diagnostic::new(code, "request", error)
        })?;
    if crate::engine_runtime::projection_admission_required(request)
        || ["entry", "exit"].iter().any(|key| decision.signals[*key]["op"] == "calendar.event_date")
    {
        crate::runtime_input_roles::validate_projection_roles(request).map_err(|error| {
            Diagnostic::new("unsupported_projection_roles", "strategy.decision_plan", error)
        })?;
    }
    let mut required = vec!["execution_rows".to_string(), "session_windows".to_string()];
    required.extend(
        request
            .data_requirements
            .external_features
            .iter()
            .map(|f| format!("reference_rows.{}", f.feature_id)),
    );
    if !request.data_requirements.external_features.is_empty() {
        required.push("eligibility_mapping".into());
    }
    if needs_stock_evidence(request) {
        required.push("stock_basis_action_evidence".into());
    }
    if multivenue.is_some() {
        required.push("multivenue_perpetual_evidence".into());
    } else if futures.is_some() {
        required.push("expiring_futures_evidence".into());
    } else if sim.perpetual_execution_spec.is_some() {
        required.push("execution_stream.account_inputs".into());
    } else if sim.cash_quantity_capability.is_some() {
        required.push("cash_execution_evidence".into());
    } else if sim.account.balance_mode == BalanceMode::Cash {
        return Err(Diagnostic::new(
            "cash_quantity_runtime_adapter_unavailable",
            "simulation.cash_quantity_capability",
            "cash balance requires an explicit capability",
        ));
    };

    let mut identity = json!([
        version,
        request.request_hash,
        compiled,
        required,
        summary,
        capabilities::authority_digest()
    ]);
    identity.as_array_mut().expect("plan identity array").push(json!(admission_intent));
    if let Some(futures) = &futures {
        let digest = crate::expiring_futures::exact_digest(futures)
            .map_err(|e| Diagnostic::new("invalid_expiring_futures", "strategy", e))?;
        identity.as_array_mut().expect("plan identity array").push(json!(digest));
    }
    if let Some(plan) = &multivenue {
        let digest = crate::perpetual_portfolio::exact_digest(plan)
            .map_err(|e|Diagnostic::new("invalid_multivenue_perpetual","strategy",e))?;
        identity.as_array_mut().expect("plan identity array").push(json!(digest));
    }
    let bytes = serde_json::to_vec(&identity)
        .map_err(|e| Diagnostic::new("invalid_request", "request", e))?;
    Ok(ValidatedPlan {
        rules_version: RULES_VERSION,
        request_digest: request.request_hash.clone(),
        compiled,
        required_evidence: required,
        capability_summary: summary,
        plan_hash: format!("{:x}", Sha256::digest(bytes)),
    })
}

fn needs_stock_evidence(request: &EngineRequestV2) -> bool {
    request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .and_then(|c| c.get("stock_price_basis_policy"))
        .is_some()
        && request.data_requirements.bar_time.price_model.price_basis
            != crate::engine_request::BarPriceBasisV1::Raw
}

fn binance_contract_spec_digest(request: &EngineRequestV2) -> Result<Option<&str>, Diagnostic> {
    let data = &request.data_requirements;
    let options = &data.provider_config["provider_options"];
    let Some(value) = options.get("archived_contract_spec_sha256") else { return Ok(None); };
    value.as_str().filter(|digest| {
        data.provider == "binance" && options["market_type"] == "usdt_perpetual"
            && crate::binance_market_data_ingress::contract_spec::valid_digest(digest)
    }).map(Some).ok_or_else(|| Diagnostic::new("binance_archived_contract_spec_invalid",
        "data_requirements.provider_config.provider_options.archived_contract_spec_sha256",
        "a lowercase SHA-256 pin requires Binance USDT perpetual data"))
}

pub(crate) fn bind_manifest(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
) -> Result<(), Diagnostic> {
    if let Some(pin) = SealedBundleReuse::parse(&request.data_requirements.provider_config)? {
        if pin.bundle_id != manifest.bundle_id || pin.content_hash != manifest.seal.content_hash {
            return Err(Diagnostic::new("sealed_bundle_mismatch", "data.sealed_bundle_reuse",
                "The sealed manifest does not match the requested bundle_id and content_hash"));
        }
    }
    if binance_contract_spec_digest(request)? != manifest.execution_stream.archived_contract_spec_sha256.as_deref() {
        return Err(Diagnostic::new("binance_archived_contract_spec_mismatch",
            "sealed_manifest.execution_stream.archived_contract_spec_sha256",
            "sealed contract specification differs from the preflight request"));
    }
    if let Some(plan) = crate::expiring_futures::request_plan(request)
        .map_err(|e| Diagnostic::new("invalid_expiring_futures", "strategy", e))? {
        crate::expiring_futures::sealed_evidence(&plan, manifest)
            .map_err(|e| Diagnostic::new("invalid_expiring_futures_evidence", "sealed_manifest.expiring_futures_evidence", e))?;
    } else if manifest.expiring_futures_evidence.is_some() {
        return Err(Diagnostic::new("unexpected_expiring_futures_evidence", "sealed_manifest.expiring_futures_evidence",
            "futures evidence requires an expiring futures request"));
    }
    if let Some(plan) = crate::perpetual_portfolio::request_plan(request)
        .map_err(|e|Diagnostic::new("invalid_multivenue_perpetual","strategy",e))? {
        crate::perpetual_portfolio::evidence(&plan,manifest)
            .map_err(|e|Diagnostic::new("invalid_multivenue_perpetual_evidence","sealed_manifest.multivenue_perpetual_evidence",e))?;
    } else if manifest.multivenue_perpetual_evidence.is_some() {
        return Err(Diagnostic::new("unexpected_multivenue_perpetual_evidence","sealed_manifest","wallet evidence requires its matching plan"));
    }
    if needs_stock_evidence(request) && manifest.tables.stock_basis_action_evidence.is_none() {
        return Err(Diagnostic::new(
            "invalid_bundle",
            "sealed_manifest.tables.stock_basis_action_evidence",
            "adjusted stock prices require sealed corporate-action evidence",
        ));
    }
    RuntimeMarketDataBundle::validate_cash_batch_source_request(request, manifest).map_err(
        |error| Diagnostic::new(
            "sealed_execution_identity_mismatch",
            "sealed_manifest.execution_stream",
            error,
        ),
    )?;
    if request.simulation.perpetual_execution_spec.is_some()
        != manifest.execution_stream.account_inputs.is_some()
    {
        return Err(Diagnostic::new(
            "invalid_bundle",
            "sealed_manifest.execution_stream.account_inputs",
            "perpetual account evidence must match account model",
        ));
    }
    if request
        .simulation
        .cash_quantity_capability
        .as_ref()
        .is_some_and(|c| {
            matches!(
                c["schema_version"].as_str(),
                Some(
                    "cash_quantity_execution.v3"
                        | "cash_quantity_execution.v4"
                        | "cash_quantity_execution.v5"
                )
            )
        })
        && !manifest
            .tables
            .cash_execution_evidence
            .as_ref()
            .is_some_and(|t| {
                matches!(
                    t.role.as_str(),
                    "cash_execution_evidence_v2" | "cash_execution_evidence_v3"
                )
            })
    {
        return Err(Diagnostic::new(
            "cash_v3_sidecar_required",
            "sealed_manifest.tables.cash_execution_evidence",
            "sealed cash dual-price evidence required",
        ));
    }
    Ok(())
}

// Execution replays the files through its existing native decoder. Both entry
// points first bind exactly the same request, rules, stream and sidecar identities.
pub(crate) fn execution_guard(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
    prepared: Option<&Admission>,
) -> Result<CompiledRoutePlan, Diagnostic> {
    // A raw sealed EngineRequest without a prepared plan is the existing replay
    // contract. Public strategy submissions have already passed NewRun admission.
    let defaults = Options {
        admission_intent: AdmissionIntent::CompatibilityVerification,
        ..Options::default()
    };
    let options = prepared.map_or(&defaults, |a| &a.options);
    if options.admission_intent == AdmissionIntent::HistoricalRead {
        return Err(Diagnostic::new("read_only_plan", "options.admission_intent", "Historical reads cannot authorize execution"));
    }
    let raw = serde_json::to_value(request)
        .map_err(|e| Diagnostic::new("invalid_request", "request", e))?;
    terms::validate(&raw)?;
    let summary = capabilities::summary(&raw, options)?;
    let version = prepared.map_or(RULES_VERSION, |a| a.rules_version.as_str());
    let plan = prepare(request, version, summary, options.admission_intent).map_err(|mut diagnostic| {
        if diagnostic.code == "invalid_computed_field_domain" {
            // A computed field can become unbound because the request removed a
            // reference still present in the seal. Preserve the identity failure.
            if let Err(error) = validate_v3_reference_identity_binding(request, manifest) {
                return Diagnostic::new(
                    "sealed_execution_identity_mismatch",
                    "sealed_manifest.reference_streams",
                    error,
                );
            }
        }
        if diagnostic.code.starts_with("reference_max_age_duration_") {
            diagnostic.message = format!("invalid EngineRequest: {}", diagnostic.message);
        }
        diagnostic
    })?;
    if let Some(admission) = prepared {
        check_hash(&plan, &admission.plan_hash)?;
    }
    require_candidate(request, options)?;
    bind_manifest(request, manifest)?;
    Ok(plan.compiled)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Admission {
    rules_version: String,
    plan_hash: String,
    #[serde(default)]
    options: Options,
}

fn check_hash(plan: &ValidatedPlan, expected: &str) -> Result<(), Diagnostic> {
    if plan.plan_hash != expected {
        return Err(Diagnostic::new(
            "stale_plan_hash",
            "plan_hash",
            "plan does not match current request and rules",
        ));
    }
    Ok(())
}

pub(crate) fn command(
    bind: bool,
    payload: Value,
    canceled: &dyn Fn() -> bool,
) -> Result<Value, Diagnostic> {
    let invalid = |e| Diagnostic::new("invalid_request", "payload", e);
    if !bind {
        let input: PrepareInput = serde_json::from_value(payload).map_err(invalid)?;
        let (_, plan) = plan_for(input.request, &input.rules_version, &input.options)?;
        return serde_json::to_value(plan).map_err(invalid);
    }
    let input: BindInput = serde_json::from_value(payload).map_err(invalid)?;
    let (request, plan) = plan_for(input.request, &input.rules_version, &input.options)?;
    check_hash(&plan, &input.plan_hash)?;
    let manifest: MarketDataBundleV3 = serde_json::from_value(input.sealed_manifest)
        .map_err(|e| Diagnostic::new("invalid_bundle", "sealed_manifest", e))?;
    bind_manifest(&request, &manifest)?;
    let content_hash = manifest.seal.content_hash.clone();
    let invalid_evidence = |e: String| Diagnostic::new("invalid_bundle", "sealed_manifest", e);
    if let Some(raw) = &request.simulation.perpetual_execution_spec {
        let spec = crate::perpetual_request_contract::decode(raw)
            .map_err(|e| invalid_evidence(e.to_string()))?;
        RuntimeMarketDataBundle::verify_perpetual_account_inputs(
            &manifest,
            &input.bundle_root,
            spec.account,
        )
        .map_err(invalid_evidence)?;
    }
    if let Some(plan) = crate::expiring_futures::request_plan(&request)
        .map_err(|e|Diagnostic::new("invalid_expiring_futures","strategy",e))? {
        crate::expiring_futures::replay_sealed(&plan, &manifest, &input.bundle_root, canceled)
            .map_err(|e| Diagnostic::new(e.code(), "sealed_manifest", e))?;
    } else {
        crate::market_data_kernel::replay_market_data_bundle_v3_with_cancellation(
            MarketDataBundleV3ReplayInput { manifest, bundle_root:input.bundle_root,
                batch_rows:crate::market_data_kernel::MAX_BATCH_ROWS },
            canceled,
        ).map_err(invalid_evidence)?;
    }
    Ok(
        json!({"plan_hash":plan.plan_hash,"request_digest":plan.request_digest,"sealed_content_hash":content_hash}),
    )
}

fn require_candidate(request: &EngineRequestV2, options: &Options) -> Result<(), Diagnostic> {
    fn unresolved(v: &Value, request: &EngineRequestV2) -> bool {
        if let Some(name) = v.get("param_ref").and_then(Value::as_str) {
            return !request.workflow.resolved_parameters.contains_key(name);
        }
        match v {
            Value::Object(m) => m.values().any(|v| unresolved(v, request)),
            Value::Array(a) => a.iter().any(|v| unresolved(v, request)),
            _ => false,
        }
    }
    let decision = serde_json::to_value(&request.strategy.decision_plan)
        .map_err(|e| Diagnostic::new("invalid_request", "strategy.decision_plan", e))?;
    if options.input_validation
        || matches!(
            request.workflow.workflow_id,
            crate::config::WorkflowId::WalkForwardAnalysis
                | crate::config::WorkflowId::RollingValidation
        ) && request.workflow.window.is_none()
        || unresolved(&decision, request)
        || unresolved(&request.simulation.fill_model, request)
    {
        return Err(Diagnostic::new(
            "unbound_candidate",
            "workflow.resolved_parameters",
            "bind requires an executable candidate with resolved parameters",
        ));
    }
    Ok(())
}
fn plan_for(
    raw: Value,
    version: &str,
    options: &Options,
) -> Result<(EngineRequestV2, ValidatedPlan), Diagnostic> {
    terms::validate(&raw)?;
    let summary = capabilities::summary(&raw, options)?;
    let request: EngineRequestV2 = serde_json::from_value(raw)
        .map_err(|e| Diagnostic::new("invalid_request", "request", e))?;
    let plan = prepare(&request, version, summary, options.admission_intent)?;
    Ok((request, plan))
}
