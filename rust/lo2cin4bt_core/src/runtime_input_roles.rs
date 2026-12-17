use crate::computed_fields::dependency_plan::{ConditionReferenceSource, DependencyPlan};
use crate::computed_fields::{materialize_computed_field_specs, ComputedFieldEvaluationDomain};
use crate::engine_request::{EngineRequestV2, OperationId, RunScopeId};
use crate::runtime_route::{classify_runtime_route, RuntimeRoute};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const STRATEGY_INPUT_ROLES_SCHEMA_VERSION: &str = "strategy_input_roles.v1";
pub(crate) const STRATEGY_INPUT_ROLES_CONTRACT_ID: &str = "lo2cin4bt.strategy_input_roles.v1";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StrategyInputRoleReasonV1 {
    pub(crate) root: String,
    pub(crate) role: String,
    pub(crate) target: String,
    pub(crate) reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StrategyInputRolesV1 {
    pub(crate) schema_version: String,
    pub(crate) contract_id: String,
    pub(crate) analysis_status: String,
    pub(crate) request_hash: String,
    pub(crate) bundle_id: String,
    pub(crate) bundle_content_hash: String,
    pub(crate) required_reference_ids: Vec<String>,
    pub(crate) comparison_only_reference_ids: Vec<String>,
    pub(crate) required_execution_fields: Vec<String>,
    pub(crate) reasons: Vec<StrategyInputRoleReasonV1>,
    pub(crate) unresolved_paths: Vec<String>,
    pub(crate) diagnostics: Vec<String>,
    pub(crate) roles_identity_hash: String,
}

struct RoleAnalysis<'a> {
    request: &'a EngineRequestV2,
    reference_ids: &'a BTreeSet<String>,
    plan: Option<DependencyPlan>,
    domains: BTreeMap<String, Option<String>>,
    required_references: BTreeSet<String>,
    required_execution_fields: BTreeSet<String>,
    reasons: Vec<StrategyInputRoleReasonV1>,
    unresolved_paths: BTreeSet<String>,
    diagnostics: BTreeSet<String>,
}

impl<'a> RoleAnalysis<'a> {
    fn new(request: &'a EngineRequestV2, reference_ids: &'a BTreeSet<String>) -> Self {
        Self {
            request,
            reference_ids,
            plan: None,
            domains: BTreeMap::new(),
            required_references: BTreeSet::new(),
            required_execution_fields: BTreeSet::new(),
            reasons: Vec::new(),
            unresolved_paths: BTreeSet::new(),
            diagnostics: BTreeSet::new(),
        }
    }

    fn unsupported(&mut self, path: impl Into<String>, diagnostic: impl Into<String>) {
        let path = path.into();
        let diagnostic = diagnostic.into();
        self.unresolved_paths.insert(path.clone());
        self.diagnostics.insert(format!("{path}: {diagnostic}"));
    }

    fn record_reference(&mut self, root: &str, target: &str, reason: impl Into<String>) {
        if self.reference_ids.contains(target) {
            self.required_references.insert(target.to_string());
            self.reasons.push(StrategyInputRoleReasonV1 {
                root: root.to_string(),
                role: "required_reference".to_string(),
                target: target.to_string(),
                reason: reason.into(),
            });
        } else {
            self.unsupported(root, format!("reference is not sealed: {target}"));
        }
    }

    fn record_raw(&mut self, root: &str, raw: &str, reason: impl Into<String>) {
        let raw = normalize(raw);
        if self.request.data_requirements.panel_pit.as_ref().is_some_and(|p|p.contains(&raw)) {
            self.reasons.push(StrategyInputRoleReasonV1 {
                root: root.to_string(), role: "required_panel".into(), target: raw, reason: reason.into()
            });
            return;
        }
        if self.reference_ids.contains(&raw) {
            self.record_reference(root, &raw, reason);
            return;
        }
        if execution_fields().iter().any(|field| *field == raw) {
            self.required_execution_fields.insert(raw.clone());
            self.reasons.push(StrategyInputRoleReasonV1 {
                root: root.to_string(),
                role: "required_execution".to_string(),
                target: raw,
                reason: reason.into(),
            });
            return;
        }
        self.unsupported(root, format!("unresolved raw field or alias: {raw}"));
    }

    fn record_node_raw(&mut self, root: &str, node_name: &str, raw: &str) {
        let Some(domain) = self
            .domains
            .get(node_name)
            .and_then(Option::as_deref)
            .map(str::to_string)
        else {
            self.record_raw(
                root,
                raw,
                format!("computed field {node_name} consumes raw input {raw}"),
            );
            return;
        };
        if !self.reference_ids.contains(&domain) {
            self.unsupported(
                root,
                format!("computed field {node_name} has an unsealed evaluation domain: {domain}"),
            );
            return;
        }
        if normalize(raw) != "close" && normalize(raw) != normalize(&domain) {
            self.unsupported(
                root,
                format!(
                    "computed field {node_name} reference-domain raw field is not supported: {raw}"
                ),
            );
            return;
        }
        self.record_reference(
            root,
            &domain,
            format!(
                "computed field {node_name} evaluation_domain=ReferenceStream maps {raw} to sealed feature {domain}"
            ),
        );
    }

    fn collect_closure(
        &mut self,
        root: &str,
        closure: &crate::computed_fields::dependency_plan::DependencyClosure,
        direct_fields: &BTreeSet<String>,
    ) {
        let Some(plan) = self.plan.clone() else {
            self.unsupported(root, "static dependency plan is unavailable");
            return;
        };
        for direct in direct_fields {
            let is_computed = plan.node(direct).is_some();
            if !is_computed {
                self.record_raw(
                    root,
                    direct,
                    format!("route root directly consumes {direct}"),
                );
            }
        }
        for node_name in &closure.computed_fields {
            let node = plan.node(node_name).map(|node| {
                (
                    node.name.clone(),
                    node.raw_references.iter().cloned().collect::<Vec<_>>(),
                )
            });
            let Some((node_name, raw_references)) = node else {
                self.unsupported(root, format!("dependency node is missing: {node_name}"));
                continue;
            };
            for raw in raw_references {
                self.record_node_raw(root, &node_name, &raw);
            }
        }
    }

    fn collect_root(&mut self, root_path: &str, root: &str) {
        let normalized = normalize(root);
        if normalized.is_empty() {
            self.unsupported(root_path, "route root is empty");
            return;
        }
        let Some(plan) = self.plan.as_ref() else {
            self.unsupported(root_path, "static dependency plan is unavailable");
            return;
        };
        match plan.closure_for_roots(&[normalized.as_str()]) {
            Ok(closure) => {
                let direct = BTreeSet::from([normalized]);
                self.collect_closure(root_path, &closure, &direct);
            }
            Err(error) => self.unsupported(root_path, error.to_string()),
        }
    }

    fn collect_condition(&mut self, root_path: &str, condition: &Value) {
        if !condition.is_object() {
            self.unsupported(root_path, "condition must be an object");
            return;
        }
        if condition["op"] == "position.hold_sessions" {
            if root_path != "signals.exit" || !crate::engine_runtime::cash_signal::Policy::parse(self.request)
                .is_ok_and(|policy| policy.hold_sessions.is_some()) {
                self.unsupported(root_path, "holding timer requires a cash next-open exit");
            } else {
                self.reasons.push(StrategyInputRoleReasonV1 {
                    root: root_path.into(),
                    role: "position_state".into(),
                    target: "position.hold_sessions".into(),
                    reason: "counts execution sessions from a confirmed entry fill".into(),
                });
            }
            return;
        }
        // Check the entire shape before collecting fields. A stray "field"
        // must never turn a malformed calendar node into a price condition.
        if condition["op"] == "calendar.event_date" {
            if !matches!(root_path, "signals.entry" | "signals.exit")
                || !explicit_calendar_route(self.request)
            {
                self.unsupported(
                    root_path,
                    "calendar.event_date requires paired single-run cash v4 signals",
                );
            } else if let Err(error) = crate::calendar_schedule::explicit_event_dates(condition) {
                self.unsupported(root_path, error);
            } else {
                self.reasons.push(StrategyInputRoleReasonV1 {
                    root: root_path.to_string(),
                    role: "pure_calendar".into(),
                    target: "calendar.event_date".into(),
                    reason: "pre-scheduled inline sessions consume no market fields".into(),
                });
            }
            return;
        }
        let pure_calendar =
            match condition_is_pure_calendar(condition, root_path == "rebalance.trigger") {
                Ok(pure) => pure,
                Err(error) => {
                    self.unsupported(root_path, error);
                    return;
                }
            };
        let mut fields = BTreeSet::new();
        let mut previous = BTreeSet::new();
        condition.collect_dependency_references(&mut fields, &mut previous);
        if fields.is_empty() && !pure_calendar {
            self.unsupported(root_path, "opaque condition has no typed field roots");
            return;
        }
        let Some(plan) = self.plan.as_ref() else {
            self.unsupported(root_path, "static dependency plan is unavailable");
            return;
        };
        match plan.closure_for_condition(condition) {
            Ok(closure) => self.collect_closure(root_path, &closure, &fields),
            Err(error) => self.unsupported(root_path, error.to_string()),
        }
    }

    fn collect_routes(&mut self) {
        let decision = &self.request.strategy.decision_plan;
        if !decision.factor_pipeline.is_object()
            || !decision
                .factor_pipeline
                .as_object()
                .is_some_and(|object| object.is_empty())
        {
            self.unsupported(
                "strategy.decision_plan.factor_pipeline",
                "factor pipeline is opaque to the typed route analyzer",
            );
        }
        if let Some(rank_by) = decision.selection.get("rank_by") {
            if let Some(rank_by) = rank_by.as_str() {
                self.collect_root("selection.rank_by", rank_by);
            } else {
                self.unsupported("selection.rank_by", "rank_by must be a string root");
            }
        }
        for (path, field) in crate::cross_sectional::roots(decision) {
            self.collect_root(path, field);
        }
        if let Some(score) = decision.selection.get("score") {
            if let Some(score) = score.as_str() {
                self.collect_root("selection.score", score);
            } else if !score.is_number() {
                self.unsupported("selection.score", "score must be a scalar or string root");
            }
        }
        if let Some(eligible) = decision.selection.get("eligible") {
            self.collect_condition("selection.eligible", eligible);
        }
        if let Some(trigger) = decision.rebalance.get("trigger").filter(|v| v["op"] != "target.change") {
            self.collect_condition("rebalance.trigger", trigger);
        }
        if let Some(predicate) = decision.rebalance.pointer("/event_window/target/when") {
            self.collect_condition("rebalance.event_window.target.when", predicate);
        }
        if let Some(signals) = decision.signals.as_object() {
            for key in ["entry", "exit", "rebalance"] {
                if let Some(condition) = signals.get(key) {
                    self.collect_condition(&format!("signals.{key}"), condition);
                }
            }
            if let Some(position) = signals.get("position_decision") {
                if let Some(field) = position.get("field").and_then(Value::as_str) {
                    self.collect_root("signals.position_decision.field", field);
                } else {
                    self.unsupported(
                        "signals.position_decision.field",
                        "position decision field is missing",
                    );
                }
            }
        } else {
            self.unsupported("signals", "signals route is not an object");
        }
        let reset_timer = self
            .request
            .simulation
            .fill_model
            .get("position_policy")
            .and_then(|value| value.get("on_entry_signal_while_holding"))
            .and_then(Value::as_str)
            == Some("reset_timer");
        if reset_timer {
            if let Some(entry) = decision.signals.get("entry") {
                self.collect_condition("feature_reset.entry", entry);
            } else {
                self.unsupported("feature_reset.entry", "reset_timer has no entry signal");
            }
        }
        if let Some(actions) = self
            .request
            .simulation
            .fill_model
            .get("actions")
            .and_then(Value::as_array)
        {
            for (index, action) in actions.iter().enumerate() {
                let path = format!("simulation.fill_model.actions[{index}].price");
                match action.get("price").and_then(Value::as_str) {
                    Some(price) if execution_fields().contains(&price) => {
                        self.record_raw(&path, price, "timeline action consumes execution price");
                    }
                    Some(price) => {
                        self.unsupported(&path, format!("unknown execution price: {price}"))
                    }
                    None => self.unsupported(&path, "timeline action price is missing"),
                }
            }
        }
    }

    fn finish(
        mut self,
        bundle_id: &str,
        bundle_content_hash: &str,
    ) -> Result<StrategyInputRolesV1, String> {
        let mut comparison_only = BTreeSet::new();
        if self.unresolved_paths.is_empty() {
            for feature in &self.request.data_requirements.external_features {
                if !self.required_references.contains(&feature.feature_id) {
                    comparison_only.insert(feature.feature_id.clone());
                    self.reasons.push(StrategyInputRoleReasonV1 {
                        root: "strategy.route_closure".to_string(),
                        role: "comparison_only".to_string(),
                        target: feature.feature_id.clone(),
                        reason: "validated route closure excludes this external feature"
                            .to_string(),
                    });
                }
            }
        }
        self.reasons.sort_by(|left, right| {
            (&left.root, &left.role, &left.target, &left.reason).cmp(&(
                &right.root,
                &right.role,
                &right.target,
                &right.reason,
            ))
        });
        let mut report = StrategyInputRolesV1 {
            schema_version: STRATEGY_INPUT_ROLES_SCHEMA_VERSION.to_string(),
            contract_id: STRATEGY_INPUT_ROLES_CONTRACT_ID.to_string(),
            analysis_status: if self.unresolved_paths.is_empty() {
                "supported".to_string()
            } else {
                "unsupported".to_string()
            },
            request_hash: self.request.request_hash.clone(),
            bundle_id: bundle_id.to_string(),
            bundle_content_hash: bundle_content_hash.to_string(),
            required_reference_ids: self.required_references.into_iter().collect(),
            comparison_only_reference_ids: comparison_only.into_iter().collect(),
            required_execution_fields: self.required_execution_fields.into_iter().collect(),
            reasons: self.reasons,
            unresolved_paths: self.unresolved_paths.into_iter().collect(),
            diagnostics: self.diagnostics.into_iter().collect(),
            roles_identity_hash: String::new(),
        };
        let mut canonical = serde_json::to_value(&report)
            .map_err(|error| format!("strategy input roles serialization failed: {error}"))?;
        canonical
            .as_object_mut()
            .ok_or_else(|| "strategy input roles did not serialize as an object".to_string())?
            .remove("roles_identity_hash");
        let bytes = serde_jcs::to_vec(&canonical)
            .map_err(|error| format!("strategy input roles canonicalization failed: {error}"))?;
        report.roles_identity_hash = format!("{:x}", Sha256::digest(bytes));
        Ok(report)
    }
}

pub(crate) fn analyze_strategy_input_roles(
    request: &EngineRequestV2,
    reference_ids: &BTreeSet<String>,
    bundle_id: &str,
    bundle_content_hash: &str,
) -> Result<StrategyInputRolesV1, String> {
    analyze_structure(
        request,
        reference_ids,
        &request.workflow.resolved_parameters,
    )
    .finish(bundle_id, bundle_content_hash)
}

/// Static admission can verify the same route closure against declared inputs.
/// Only sealed replay can establish bundle identity and actual coverage.
pub(crate) fn validate_projection_roles(request: &EngineRequestV2) -> Result<(), String> {
    let ids = request
        .data_requirements
        .external_features
        .iter()
        .map(|feature| feature.feature_id.clone())
        .collect();
    let workflow = &request.workflow;
    let template;
    let parameters =
        if workflow.run_scope != RunScopeId::Single && workflow.resolved_parameters.is_empty() {
            // Scalar parameters do not change field names or the dependency graph.
            // Use a declared value to materialize the template only. Each resolved
            // candidate goes through prepare again with its actual parameters.
            template = workflow
                .parameter_domains
                .iter()
                .map(|(name, domain)| {
                    let (_, values) =
                        crate::strategy_compiler::axis(domain).map_err(|e| e.to_string())?;
                    let value = values
                        .into_iter()
                        .next()
                        .ok_or_else(|| format!("empty projection parameter domain: {name}"))?;
                    Ok::<_, String>((name.clone(), value))
                })
                .collect::<Result<BTreeMap<_, _>, _>>()?;
            &template
        } else {
            &workflow.resolved_parameters
        };
    let analysis = analyze_structure(request, &ids, parameters);
    if analysis.unresolved_paths.is_empty() {
        Ok(())
    } else {
        Err(analysis
            .diagnostics
            .into_iter()
            .collect::<Vec<_>>()
            .join("; "))
    }
}

fn analyze_structure<'a>(
    request: &'a EngineRequestV2,
    reference_ids: &'a BTreeSet<String>,
    parameters: &BTreeMap<String, Value>,
) -> RoleAnalysis<'a> {
    let mut analysis = RoleAnalysis::new(request, reference_ids);
    match materialize_computed_field_specs(
        &request.strategy.decision_plan.computed_fields,
        parameters,
        &request.data_requirements.symbols,
    ) {
        Ok(specs) => {
            analysis.domains = specs
                .iter()
                .map(|spec| {
                    (
                        normalize(&spec.name),
                        spec.evaluation_domain.as_ref().map(|domain| match domain {
                            ComputedFieldEvaluationDomain::ReferenceStream { feature_id } => {
                                normalize(feature_id)
                            }
                        }),
                    )
                })
                .collect();
            let market_fields = reference_ids
                .iter()
                .map(|name| (name.clone(), Vec::new()))
                .collect::<BTreeMap<_, _>>();
            let initial_fields = execution_fields()
                .iter()
                .map(|field| (*field).to_string())
                .chain(reference_ids.iter().cloned())
                .chain(request.data_requirements.panel_pit.iter()
                    .flat_map(|p|p.fields.keys().cloned().chain(std::iter::once("pit_active".into()))))
                .collect::<Vec<_>>();
            match DependencyPlan::from_specs(&market_fields, &initial_fields, &specs) {
                Ok(plan) => {
                    analysis.plan = Some(plan);
                    analysis.collect_routes();
                }
                Err(error) => analysis
                    .unsupported("strategy.decision_plan.computed_fields", error.to_string()),
            }
        }
        Err(error) => analysis.unsupported(
            "strategy.decision_plan.computed_fields",
            format!("computed field contract is not statically analyzable: {error}"),
        ),
    }
    analysis
}

fn execution_fields() -> &'static [&'static str] {
    &["open", "high", "low", "close", "volume"]
}

fn normalize(value: &str) -> String {
    value.trim().to_lowercase()
}

fn explicit_calendar_route(request: &EngineRequestV2) -> bool {
    let decision = &request.strategy.decision_plan;
    request.workflow.run_scope == RunScopeId::Single
        && request
            .simulation
            .cash_quantity_capability
            .as_ref()
            .is_some_and(|cap| cap["schema_version"] == "cash_quantity_execution.v4")
        && decision.rebalance.get("event_window").is_none()
        && ["entry", "exit"]
            .iter()
            .all(|key| decision.signals[*key]["op"] == "calendar.event_date")
        && classify_runtime_route(request) == Ok(RuntimeRoute::CalendarOverlay)
}

fn condition_is_pure_calendar(value: &Value, trigger: bool) -> Result<bool, String> {
    let Some(object) = value.as_object() else {
        return Ok(false);
    };
    if let Some(op) = value["op"]
        .as_str()
        .filter(|op| op.starts_with("calendar."))
    {
        return match OperationId::deserialize(&value["op"]) {
            Ok(OperationId::CalendarEventDate) => {
                Err("calendar.event_date must be a direct entry or exit signal".into())
            }
            Ok(OperationId::CalendarMonthNthTradingDay | OperationId::CalendarWeekday)
                if trigger =>
            {
                crate::calendar_schedule::validate_schedule_shape(value).map(|_| true)
            }
            Ok(
                OperationId::CalendarEverySession
                | OperationId::CalendarFirstSession
                | OperationId::CalendarMonthStart
                | OperationId::CalendarMonthEnd
                | OperationId::CalendarQuarterStart
                | OperationId::CalendarQuarterEnd
                | OperationId::CalendarYearStart
                | OperationId::CalendarYearEnd,
            ) if object.len() == 1 => Ok(true),
            _ => Err(format!("unsupported calendar condition: {op}")),
        };
    }
    // Visit every child even after a price root, so mixed trees fail closed.
    let mut pure = true;
    for (key, child) in object {
        match key.as_str() {
            "all" | "any" | "nodes" => {
                let children = child
                    .as_array()
                    .ok_or("condition children must be an array")?;
                for item in children {
                    pure &= condition_is_pure_calendar(item, false)?;
                }
            }
            "not" | "node" => pure &= condition_is_pure_calendar(child, false)?,
            _ => pure = false,
        }
    }
    Ok(pure)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    const REQUEST_FIXTURE: &str = include_str!(
        "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    );

    fn fixture_request() -> EngineRequestV2 {
        let fixture: Value = serde_json::from_str(REQUEST_FIXTURE).expect("request fixture");
        serde_json::from_value(fixture["requests"][0].clone()).expect("engine request")
    }

    fn reference_ids(request: &EngineRequestV2) -> BTreeSet<String> {
        request
            .data_requirements
            .external_features
            .iter()
            .map(|feature| feature.feature_id.clone())
            .collect()
    }

    #[test]
    fn f2d2_i1_benchmark_named_action_feature_is_required_and_comparison_is_explicit() {
        let mut request = fixture_request();
        request.data_requirements.external_features[0].feature_id = "benchmark_vix".to_string();
        request.strategy.decision_plan.selection["rank_by"] = "benchmark_vix".into();
        let ids = reference_ids(&request);
        let required = analyze_strategy_input_roles(&request, &ids, "bundle", "content")
            .expect("required role analysis");
        assert_eq!(required.analysis_status, "supported");
        assert_eq!(required.required_reference_ids, vec!["benchmark_vix"]);
        assert!(required.comparison_only_reference_ids.is_empty());

        request.strategy.decision_plan.selection["rank_by"] = "momentum_60".into();
        let comparison = analyze_strategy_input_roles(&request, &ids, "bundle", "content")
            .expect("comparison role analysis");
        assert_eq!(comparison.analysis_status, "supported");
        assert!(comparison.required_reference_ids.is_empty());
        assert_eq!(
            comparison.comparison_only_reference_ids,
            vec!["benchmark_vix"]
        );

        request.data_requirements.external_features[0].feature_id = "reference_alpha".to_string();
        request.strategy.decision_plan.selection["rank_by"] = "reference_alpha".into();
        let renamed_required =
            analyze_strategy_input_roles(&request, &reference_ids(&request), "bundle", "content")
                .expect("renamed required role analysis");
        assert_eq!(renamed_required.analysis_status, "supported");
        assert_eq!(
            renamed_required.required_reference_ids,
            vec!["reference_alpha"]
        );
        assert!(renamed_required.comparison_only_reference_ids.is_empty());

        request.strategy.decision_plan.selection["rank_by"] = "momentum_60".into();
        let renamed_comparison =
            analyze_strategy_input_roles(&request, &reference_ids(&request), "bundle", "content")
                .expect("renamed comparison role analysis");
        assert_eq!(renamed_comparison.analysis_status, "supported");
        assert!(renamed_comparison.required_reference_ids.is_empty());
        assert_eq!(
            renamed_comparison.comparison_only_reference_ids,
            vec!["reference_alpha"]
        );
    }

    #[test]
    fn f2d2_i2_chain_nested_condition_and_reference_domain_close_close_over_raw_inputs() {
        let mut request = fixture_request();
        request.data_requirements.external_features[0].feature_id = "benchmark_vix".to_string();
        request.strategy.decision_plan.computed_fields = serde_json::json!([
            {
                "name": "ref_sma",
                "op": "indicator.sma",
                "source": "close",
                "period": 3,
                "evaluation_domain": {"kind": "reference_stream", "feature_id": "benchmark_vix"}
            },
            {"name": "cross_input", "op": "math.add", "source": "ref_sma", "right_source": "benchmark_vix"},
            {"name": "unused", "op": "indicator.sma", "source": "close", "period": 200}
        ])
        .as_array()
        .expect("computed fields array")
        .clone();
        request.strategy.decision_plan.selection["rank_by"] = "cross_input".into();
        request.strategy.decision_plan.selection["eligible"] = serde_json::json!({
            "all": [
                {"field": "cross_input", "op": "gt", "right": 0.0},
                {"field": "close", "op": "crosses_above", "right": 0.0}
            ]
        });
        let report =
            analyze_strategy_input_roles(&request, &reference_ids(&request), "bundle", "content")
                .expect("chain role analysis");
        assert_eq!(report.analysis_status, "supported");
        assert_eq!(report.required_reference_ids, vec!["benchmark_vix"]);
        assert!(report
            .required_execution_fields
            .contains(&"close".to_string()));
        assert!(!report
            .required_execution_fields
            .contains(&"unused".to_string()));
        assert!(report
            .reasons
            .iter()
            .any(|reason| reason.root == "selection.rank_by" && reason.target == "benchmark_vix"));
    }

    #[test]
    fn f2d2_i3_unresolved_action_alias_is_unsupported_not_optional() {
        let mut request = fixture_request();
        request.strategy.decision_plan.selection["rank_by"] = "missing_alias".into();
        let report =
            analyze_strategy_input_roles(&request, &reference_ids(&request), "bundle", "content")
                .expect("unsupported role report");
        assert_eq!(report.analysis_status, "unsupported");
        assert!(report
            .unresolved_paths
            .iter()
            .any(|path| path == "selection.rank_by"));
        assert!(report.required_reference_ids.is_empty());
        assert!(report.comparison_only_reference_ids.is_empty());
    }

    #[test]
    fn f2d2_i3_opaque_condition_is_unsupported_not_optional() {
        let mut request = fixture_request();
        request.strategy.decision_plan.selection["eligible"] = serde_json::json!({
            "op": "calendar.every_session",
            "right": 1.0
        });
        let report =
            analyze_strategy_input_roles(&request, &reference_ids(&request), "bundle", "content")
                .expect("opaque condition role report");
        assert_eq!(report.analysis_status, "unsupported");
        assert!(report
            .unresolved_paths
            .iter()
            .any(|path| path == "selection.eligible"));
        assert!(report.comparison_only_reference_ids.is_empty());
    }

    #[test]
    fn f2d2_i3_rank_position_reset_and_calendar_routes_have_explicit_roots() {
        let mut rank = fixture_request();
        rank.strategy.decision_plan.selection["rank_by"] = "momentum_60".into();
        rank.strategy.decision_plan.selection["eligible"] = serde_json::json!({
            "field": "close",
            "op": "gt",
            "right": 0.0
        });
        let rank_report =
            analyze_strategy_input_roles(&rank, &reference_ids(&rank), "bundle", "content")
                .expect("rank role analysis");
        assert_eq!(rank_report.analysis_status, "supported");
        assert!(rank_report
            .required_execution_fields
            .contains(&"close".to_string()));

        let mut position = rank.clone();
        position.strategy.decision_plan.selection = serde_json::json!({});
        position.strategy.decision_plan.signals = serde_json::json!({
            "position_decision": {"field": "momentum_60"}
        });
        position.strategy.decision_plan.rebalance = serde_json::json!({
            "trigger": {"op": "calendar.every_session"}
        });
        let position_report =
            analyze_strategy_input_roles(&position, &reference_ids(&position), "bundle", "content")
                .expect("position role analysis");
        assert_eq!(position_report.analysis_status, "supported");
        assert!(position_report
            .required_execution_fields
            .contains(&"close".to_string()));

        let mut reset = rank;
        reset.strategy.decision_plan.rebalance = serde_json::json!({
            "trigger": {"op": "calendar.first_session"}
        });
        reset.strategy.decision_plan.signals = serde_json::json!({
            "entry": {"field": "momentum_60", "op": "gt", "right": 0.0}
        });
        reset.simulation.fill_model["position_policy"] = serde_json::json!({
            "on_entry_signal_while_holding": "reset_timer"
        });
        let reset_report =
            analyze_strategy_input_roles(&reset, &reference_ids(&reset), "bundle", "content")
                .expect("reset role analysis");
        assert_eq!(reset_report.analysis_status, "supported");
        assert!(reset_report
            .reasons
            .iter()
            .any(|reason| reason.root == "feature_reset.entry"));
    }
}
