use crate::runtime_route::CashSchema;
use crate::strategy_sources::AdmissionIntent;
use super::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeSet;
use std::sync::LazyLock;

const AUTHORITY_JSON: &str =
    include_str!("../../../../backtester/contracts/runtime/execution-capability-authority-v1.json");
static AUTHORITY: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(AUTHORITY_JSON).expect("bundled capability authority"));
use crate::strategy_compiler::OPS as REGISTRY;

mod catalog;

pub(crate) fn strategy_capabilities() -> Value {
    let combinations: Vec<_> = AUTHORITY["output_capabilities"].as_array().unwrap().iter()
        .filter_map(|cap| {
            let models: Vec<_> = cap["account_models"].as_array()?.iter()
                .filter(|model| *model != "legacy").collect();
            let workflows: Vec<_> = cap["workflow_ids"].as_array()?.iter()
                .filter(|id| *id != "statanalyser").collect();
            (!models.is_empty() && !workflows.is_empty()).then(|| json!({
                "account_models":models, "profile_ids":cap["profile_ids"],
                "workflow_ids":workflows, "materialization":cap["materialization"]
            }))
        }).collect();
    json!({
        "schema_version":"strategy_capabilities.v1",
        "version":env!("CARGO_PKG_VERSION"),
        "building_blocks":catalog::blocks(),
        "registered_operation_count":REGISTRY["ops"].as_array().unwrap().len(),
        "daily_execution_policies":AUTHORITY["daily_execution_policies"],
        "admission_intent":AdmissionIntent::NewRun,
        "authority_id":AUTHORITY["authority_id"],
        "cash_next_open":AUTHORITY["cash_next_open"],
        "daily_rank":AUTHORITY["daily_rank"],
        "daily_rank_percentage_selection":AUTHORITY["daily_rank_percentage_selection"],
        "profiles":AUTHORITY["profiles"],
        "output_combinations":combinations,
        "operations_by_usage_site":AUTHORITY["operation_usage_capabilities"]["pairs_by_usage_site"],
        "reference_alignment_policies":AUTHORITY["reference_alignment_policies"],
        "requires_preflight":true
    })
}

pub(super) fn authority_digest() -> &'static str {
    use sha2::{Digest, Sha256};
    static DIGEST: LazyLock<String> =
        LazyLock::new(|| format!("{:x}", Sha256::digest(AUTHORITY_JSON.as_bytes())));
    &DIGEST
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Options {
    pub candidate_count: Option<Value>,
    pub requested_materialization: Option<String>,
    pub direct_artifacts_enabled: bool,
    pub input_validation: bool,
    pub compilation: bool,
    pub admission_intent: AdmissionIntent,
    pub authority: Option<Value>,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            candidate_count: None,
            requested_materialization: None,
            direct_artifacts_enabled: true,
            input_validation: false,
            compilation: false,
            admission_intent: AdmissionIntent::default(),
            authority: None,
        }
    }
}
fn contains(array: &Value, value: &Value) -> bool {
    array.as_array().is_some_and(|items| items.contains(value))
}

fn collect(
    authority: &Value,
    value: &Value,
    path: &str,
    site: &str,
    found: &mut Vec<Value>,
    observed: &mut BTreeSet<String>,
) -> Result<(), Diagnostic> {
    if let Some(op) = value.get("op").and_then(Value::as_str) {
        if site.is_empty() {
            return Err(Diagnostic::new(
                "execution_capability_undeclared_usage",
                path,
                op,
            ));
        }
        let canonical = REGISTRY["alias_map"].get(op).ok_or_else(|| {
            Diagnostic::new("execution_capability_undeclared_building_block", path, op)
        })?;
        if !contains(
            &authority["operation_usage_capabilities"]["pairs_by_usage_site"][site],
            canonical,
        ) {
            return Err(Diagnostic::new(
                if contains(
                    &AUTHORITY["operation_usage_capabilities"]["pairs_by_usage_site"][site],
                    canonical,
                ) {
                    "execution_capability_undeclared_building_block_usage"
                } else {
                    "execution_capability_unsupported_building_block_usage"
                },
                path,
                op,
            ));
        }
        observed.insert(op.into());
        observed.insert(canonical.as_str().unwrap_or(op).into());
        found.push(json!({"op":canonical,"usage_site":site,"path":path}));
        if op == "indicator.formula" {
            return Ok(());
        }
    }
    if let Some(entries) = value.as_object() {
        for (key, child) in entries {
            collect(
                authority,
                child,
                &format!("{path}.{key}"),
                site,
                found,
                observed,
            )?;
        }
    } else if let Some(children) = value.as_array() {
        for (index, child) in children.iter().enumerate() {
            collect(
                authority,
                child,
                &format!("{path}.{index}"),
                site,
                found,
                observed,
            )?;
        }
    }
    Ok(())
}

pub(super) struct CapabilitySummary {
    pub value: Value,
    pub cash: Option<CashSchema>,
}

pub(super) fn summary(raw: &Value, opts: &Options) -> Result<CapabilitySummary, Diagnostic> {
    let cash = raw["simulation"].get("cash_quantity_capability")
        .map(CashSchema::parse).transpose().map_err(|_| unsupported_cash())?;
    let canonical = summary_from(raw, opts, &AUTHORITY, cash)?;
    if let Some(restriction) = &opts.authority {
        let restricted = summary_from(raw, opts, restriction, cash)?;
        if canonical != restricted {
            return Err(Diagnostic::new(
                "execution_capability_route_authority_invalid",
                "authority",
                "override cannot expand or change a compiled admission",
            ));
        }
    }
    Ok(CapabilitySummary { value: canonical, cash })
}

fn unsupported_cash() -> Diagnostic {
    Diagnostic::new(
        "cash_quantity_runtime_adapter_unavailable",
        "simulation.cash_quantity_capability.schema_version",
        "unsupported cash capability",
    )
}

fn summary_from(raw: &Value, opts: &Options, authority: &Value, schema: Option<CashSchema>) -> Result<Value, Diagnostic> {
    let strategy = &raw["strategy"];
    let decision = &strategy["decision_plan"];
    let workflow = &raw["workflow"];
    let simulation = &raw["simulation"];
    let profile_id = &strategy["strategy_profile_id"];
    let workflow_id = &workflow["workflow_id"];
    let scope = workflow["run_scope"].as_str().unwrap_or_default();
    validate_reference_policies(raw, authority)?;
    let profile = &authority["profiles"][profile_id.as_str().unwrap_or_default()];
    if profile["status"] != "active" {
        return Err(Diagnostic::new(
            "execution_capability_unknown_profile",
            "strategy.strategy_profile_id",
            profile_id,
        ));
    }
    if authority["workflows"][workflow_id.as_str().unwrap_or_default()]["status"] != "active" {
        return Err(Diagnostic::new(
            "execution_capability_unknown_workflow",
            "workflow.workflow_id",
            workflow_id,
        ));
    }
    let guard = &workflow["combo_guard"];
    let inferred = guard
        .get("selected_count")
        .or_else(|| guard.get("estimated_total_combos"))
        .filter(|n| !n.is_null() && **n != 0 && **n != "");
    let count = match opts.candidate_count.as_ref().or(inferred) {
        None => 1,
        Some(n) => n.as_u64().filter(|n| *n > 0).ok_or_else(|| {
            Diagnostic::new(
                "execution_capability_invalid_candidate_count",
                "candidate_count",
                "positive integer required",
            )
        })?,
    };
    let cash = simulation.get("cash_quantity_capability");
    let account = if simulation.get("perpetual_execution_spec").is_some() {
        "usdt_perpetual"
    } else if let Some(schema) = schema {
        match schema {
            CashSchema::StockMargin => "stock_margin",
            CashSchema::NextOpen | CashSchema::Scheduled => "cash_spot",
            CashSchema::Ledger | CashSchema::OpenQuote => return Err(unsupported_cash()),
        }
    } else if simulation["account"]["balance_mode"]=="portfolio_weights_v1" {
        "portfolio_weights_v1"
    } else {
        "legacy"
    };
    let validation = matches!(
        workflow_id.as_str(),
        Some("walk_forward_analysis" | "rolling_validation")
    );
    if validation
        && matches!(scope, "validation_train_window" | "validation_test_window")
        && !workflow["window"].is_object()
    {
        return Err(Diagnostic::new(
            "invalid_request",
            "workflow.window",
            "validation window requests require workflow.window",
        ));
    }
    let window = validation
        && matches!(scope, "validation_train_window" | "validation_test_window")
        && workflow["window"].is_object();
    let input_validation = opts.input_validation
        || opts.compilation && validation && scope == "single" && workflow["window"].is_null();
    if input_validation && !(validation && scope == "single" && workflow["window"].is_null()) {
        return Err(Diagnostic::new(
            "execution_capability_invalid_validation_input",
            "workflow",
            "validation input requires single scope and no window",
        ));
    }
    let single = workflow_id == "single_backtest" && scope == "single";
    let matrix = workflow_id == "parameter_matrix" && scope == "matrix_batch";
    if account == "portfolio_weights_v1" && !(single && count == 1 || matrix) {
        return Err(Diagnostic::new(
            "execution_capability_unsupported_account_model_combination",
            "workflow",
            "portfolio_weights_v1 requires a single backtest or parameter matrix",
        ));
    }
    let mode = opts.requested_materialization.as_deref();
    if let Some(cap) = cash {
        let bounded = (window || input_validation)
            && (schema != Some(CashSchema::NextOpen)
                || cap["execution_timing"]["mode"] == "next_bar_open_proxy")
            && (schema == Some(CashSchema::Scheduled)
                && raw["simulation"]["fill_model"]["position_policy"]["on_entry_signal_while_holding"] == "reset_timer"
                || !raw["data_requirements"]["external_features"]
                .as_array()
                .is_some_and(|features| {
                    features.iter().any(|f| {
                        matches!(
                            f["alignment"]["policy_version"].as_str(),
                            Some("asof_available.v1" | "asof_available_v1")
                        )
                    })
                }));
        if !(single || matrix || workflow_id == "parameter_matrix" && scope == "single" || bounded)
            || !matches!(mode, None | Some("full"))
        {
            return Err(Diagnostic::new(
                "cash_output_not_admitted",
                "workflow",
                "cash requires a supported workflow and full retention",
            ));
        }
        if window {
            let cash_window = serde_json::from_value(workflow["window"].clone()).map_err(|error| {
                Diagnostic::new("invalid_workflow_window", "workflow.window", error)
            })?;
            crate::engine_runtime::validate_workflow_window(&cash_window).map_err(|error| {
                Diagnostic::new("invalid_workflow_window", error.field_path, error.message)
            })?;
        }
    }
    let train = validation && scope == "validation_train_window";
    if account == "usdt_perpetual" {
        let metrics = &raw["outputs"]["metricstracker"];
        if !(single && count == 1 || matrix || window || input_validation)
            || matches!(mode, Some("summary_only")) && !(matrix || train)
            || ["benchmark_symbol", "benchmark_parquet_path"]
                .iter()
                .any(|k| metrics[*k].as_str().is_some_and(|s| !s.is_empty()))
        {
            return Err(Diagnostic::new(
                "execution_capability_unsupported_account_model_combination",
                "workflow",
                "unsupported perpetual workflow, benchmark or retention",
            ));
        }
    }
    if !input_validation
        && raw["data_requirements"]["external_features"]
            .as_array()
            .is_some_and(|fs| {
                fs.iter()
                    .any(|f| f["alignment"]["policy_version"] == "asof_available.v1")
            })
    {
        let policy = &raw["data_requirements"]["evaluation_policy"];
        if policy["contract_version"] != "evaluation-policy.v1"
            || !matches!(
                policy["start_mode"].as_str(),
                Some("cold_start" | "prehistory")
            )
        {
            return Err(Diagnostic::new(
                "execution_capability_sealed_v3_context_invalid",
                "data_requirements.evaluation_policy",
                "as-of features require an explicit evaluation policy",
            ));
        }
        let bounds = &workflow["window"];
        let parse = |key: &str| {
            bounds[key]
                .as_str()
                .and_then(|value| crate::exchange_calendar::parse_strict_iso_date(value).ok())
        };
        if !matches!((parse("history_start"),parse("start"),parse("end")),(Some(h),Some(s),Some(e)) if h<=s && s<=e)
        {
            return Err(Diagnostic::new(
                "execution_capability_sealed_v3_context_invalid",
                "workflow.window",
                "as-of features require ordered history/start/end bounds",
            ));
        }
    }
    let mut observed = BTreeSet::new();
    let mut found = Vec::new();
    for (key, site) in [
        ("computed_fields", "multi_asset.indicators"),
        ("signals", "multi_asset.condition"),
        ("selection", "multi_asset.condition"),
        ("rebalance", "multi_asset.rebalance_trigger"),
        ("allocation", ""),
    ] {
        collect(
            authority,
            &decision[key],
            key,
            site,
            &mut found,
            &mut observed,
        )?;
    }
    for (site, op) in crate::cross_sectional::operations(&decision["selection"], &decision["allocation"]) {
        collect(authority, &json!({"op":op}), op, site, &mut found, &mut observed)?;
    }
    for (site,op) in crate::execution_policy::operations(&raw["data_requirements"],simulation,&decision["rebalance"]) {
        collect(authority,&json!({"op":op}),op,site,&mut found,&mut observed)?;
    }
    if let Some(parts) = decision.as_object() {
        for (key, node) in parts {
            if !matches!(
                key.as_str(),
                "computed_fields"
                    | "signals"
                    | "selection"
                    | "rebalance"
                    | "allocation"
                    | "required_operations"
                    | "required_actions"
            ) {
                collect(authority, node, key, "", &mut found, &mut observed)?;
            }
        }
    }
    if let Some(ops) = decision["required_operations"].as_array() {
        for op in ops {
            if !observed.contains(op.as_str().unwrap_or("")) {
                return Err(Diagnostic::new(
                    "execution_capability_missing_building_block_usage_evidence",
                    "strategy.decision_plan.required_operations",
                    op,
                ));
            }
        }
    }
    if let Some(actions) = decision["required_actions"].as_array() {
        for action in actions {
            if !contains(&profile["allowed_actions"], action)
                || profile_id == "calendar_event_portfolio"
                    && action == "flatten"
                    && decision["rebalance"].get("event_window").is_none()
            {
                return Err(Diagnostic::new(
                    "execution_capability_undeclared_action",
                    "strategy.decision_plan.required_actions",
                    action,
                ));
            }
        }
    }
    let account_value = json!(account);
    let caps = authority["output_capabilities"].as_array().ok_or_else(|| {
        Diagnostic::new(
            "execution_capability_missing_output_combination_evidence",
            "authority.output_capabilities",
            "missing outputs",
        )
    })?;
    let matches_cap = |cap: &Value, mode: &str| {
        contains(&cap["account_models"], &account_value)
            && contains(&cap["profile_ids"], profile_id)
            && contains(&cap["workflow_ids"], workflow_id)
            && cap["materialization"] == mode
    };
    let s = &authority["summary_only_contract"];
    let summary = match account {
        "usdt_perpetual" => {
            opts.direct_artifacts_enabled
                && (train && caps.iter().any(|c| matches_cap(c, "summary_only"))
                    || matrix
                        && profile_id == "selection_timing_portfolio"
                        && decision["signals"].get("position_decision").is_some())
        }
        "legacy" => {
            profile_id == &s["profile_id"]
                && contains(&s["workflow_ids"], workflow_id)
                && count >= s["minimum_candidate_count"].as_u64().unwrap_or(u64::MAX)
                && raw["data_requirements"]["symbols"].as_array().map(Vec::len)
                    == s["symbol_count"].as_u64().map(|n| n as usize)
                && decision["allocation"]["method"] == s["allocation_method"]
                && s["required_signal_nodes"].as_array().is_some_and(|items| {
                    items
                        .iter()
                        .all(|k| decision["signals"][k.as_str().unwrap_or_default()].is_object())
                })
                && (opts.direct_artifacts_enabled || s["requires_direct_artifacts"] == false)
        }
        _ => false,
    };
    let selected = mode.unwrap_or(if summary { "summary_only" } else { "full" });
    if !matches!(selected, "summary_only" | "full") {
        return Err(Diagnostic::new(
            "execution_capability_unknown_materialization",
            "requested_materialization",
            selected,
        ));
    }
    if selected == "summary_only" && !summary
        || !contains(&profile["materializations"], &json!(selected))
    {
        return Err(Diagnostic::new(
            "execution_capability_unsupported_combination",
            "requested_materialization",
            selected,
        ));
    }
    let mut choices = caps.iter().filter(|c| matches_cap(c, selected));
    let output = choices.next();
    if output.is_none() || choices.next().is_some() {
        return Err(Diagnostic::new(
            "execution_capability_missing_output_combination_evidence",
            "outputs",
            "expected one matching capability",
        ));
    }
    let detail = &authority["candidate_detail_contract"];
    if !contains(&detail["required_for_materializations"], &json!(selected)) {
        return Err(Diagnostic::new(
            "execution_capability_missing_artifact_contract",
            "authority.candidate_detail_contract",
            "selected retention is not bound to the detail contract",
        ));
    }
    let output = output.expect("one matching capability");
    if output["capability_id"].as_str().is_none_or(str::is_empty)
        || output["artifact_contract_id"] != detail["contract_id"]
    {
        return Err(Diagnostic::new(
            "execution_capability_missing_output_combination_evidence",
            "authority.output_capabilities",
            "output capability must name the canonical detail contract",
        ));
    }
    // An override may restrict a compiled capability. It cannot substitute a new
    // path or symbol as proof of the selected output implementation.
    let compiled_output = AUTHORITY["output_capabilities"]
        .as_array()
        .and_then(|caps| {
            caps.iter()
                .find(|cap| cap["capability_id"] == output["capability_id"])
        });
    for (key, symbol, code) in [
        (
            "producer_evidence",
            "symbol",
            "execution_capability_missing_output_producer_evidence",
        ),
        (
            "reader_evidence",
            "symbol",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "writer_evidence",
            "symbol",
            "execution_capability_missing_output_reader_writer_evidence",
        ),
        (
            "validator_evidence",
            "symbol",
            "execution_capability_missing_output_validator_evidence",
        ),
        (
            "acceptance_tests",
            "test",
            "execution_capability_missing_output_acceptance_tests",
        ),
    ] {
        if key == "validator_evidence" && account != "usdt_perpetual" {
            continue;
        }
        if !output[key].as_array().is_some_and(|rows| {
            !rows.is_empty()
                && rows.iter().all(|r| {
                    r["path"].as_str().is_some_and(|v| !v.trim().is_empty())
                        && r[symbol].as_str().is_some_and(|v| !v.trim().is_empty())
                        && compiled_output
                            .and_then(|cap| cap[key].as_array())
                            .is_some_and(|refs| {
                                refs.iter().any(|proof| {
                                    proof["path"] == r["path"] && proof[symbol] == r[symbol]
                                })
                            })
                })
        }) {
            return Err(Diagnostic::new(
                code,
                &format!("authority.output_capabilities.{key}"),
                "missing declared output evidence",
            ));
        }
    }
    Ok(
        json!({"schema_version":"execution_capability_preflight.v1","profile_id":profile_id,"workflow_id":workflow_id,"account_model":account,"candidate_count":count,
        "result_materialization":selected,"output_capability_id":output["capability_id"],"route_authority":authority["route_authority"],
        "detail_index_contract":authority["candidate_detail_contract"],"building_block_usages":found}),
    )
}
fn validate_reference_policies(raw: &Value, authority: &Value) -> Result<(), Diagnostic> {
    let Some(features) = raw["data_requirements"]["external_features"].as_array() else {
        return Err(Diagnostic::new(
            "execution_capability_alignment_policy_invalid",
            "data_requirements.external_features",
            "external features must be an array",
        ));
    };
    for (i, feature) in features.iter().enumerate() {
        let path = format!("data_requirements.external_features[{i}].alignment");
        let align = &feature["alignment"];
        let relation = &align["session_relation"];
        let carry = &align["carry_policy"];
        let Some(version) = align.get("policy_version") else {
            if relation != "same_official_session_label" || carry != "forbidden" {
                return Err(Diagnostic::new(
                    "execution_capability_alignment_policy_invalid",
                    &path,
                    "invalid default reference alignment",
                ));
            }
            continue;
        };
        let declaration =
            &authority["reference_alignment_policies"][version.as_str().unwrap_or("")];
        if declaration["policy_version"].is_null() || &declaration["policy_version"] != version {
            return Err(Diagnostic::new(
                "execution_capability_unknown_alignment_policy",
                &path,
                "unknown reference alignment policy",
            ));
        }
        if !(relation == &declaration["session_relation"] && carry == &declaration["carry_policy"]
            || version == "asof_available.v1"
                && relation == "previous_source_session"
                && carry == "forbidden")
        {
            return Err(Diagnostic::new(
                "execution_capability_alignment_policy_invalid",
                &path,
                "reference session relation or carry policy differs",
            ));
        }
        if declaration["status"] != "active" {
            return Err(Diagnostic::new(
                "execution_capability_reserved_alignment_policy",
                &path,
                "reference alignment is reserved",
            ));
        }
    }
    Ok(())
}
