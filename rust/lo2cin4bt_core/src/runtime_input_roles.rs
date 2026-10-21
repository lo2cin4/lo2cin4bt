use crate::computed_fields::dependency_plan::{ConditionReferenceSource, DependencyPlan};
use crate::computed_fields::{
    materialize_computed_field_specs, ComputedFieldEvaluationDomain, ComputedFieldSpec,
};
use crate::engine_request::EngineRequestV2;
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
    bundle_id: &'a str,
    bundle_content_hash: &'a str,
    plan: Option<DependencyPlan>,
    specs: Vec<ComputedFieldSpec>,
    domains: BTreeMap<String, Option<String>>,
    required_references: BTreeSet<String>,
    required_execution_fields: BTreeSet<String>,
    reasons: Vec<StrategyInputRoleReasonV1>,
    unresolved_paths: BTreeSet<String>,
    diagnostics: BTreeSet<String>,
}

impl<'a> RoleAnalysis<'a> {
    fn new(
        request: &'a EngineRequestV2,
        reference_ids: &'a BTreeSet<String>,
        bundle_id: &'a str,
        bundle_content_hash: &'a str,
    ) -> Self {
        Self {
            request,
            reference_ids,
            bundle_id,
            bundle_content_hash,
            plan: None,
            specs: Vec::new(),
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
        let mut fields = BTreeSet::new();
        let mut previous = BTreeSet::new();
        condition.collect_dependency_references(&mut fields, &mut previous);
        if fields.is_empty() && !condition_is_pure_calendar(condition) && !condition.is_null() {
            if !condition
                .as_object()
                .is_some_and(|object| object.is_empty())
            {
                self.unsupported(root_path, "opaque condition has no typed field roots");
                return;
            }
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
        if let Some(trigger) = decision.rebalance.get("trigger") {
            if !trigger
                .get("op")
                .and_then(Value::as_str)
                .is_some_and(|op| op.starts_with("calendar."))
            {
                self.collect_condition("rebalance.trigger", trigger);
            }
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
                    Some(price) if execution_fields().iter().any(|field| *field == price) => {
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

    fn finish(mut self) -> Result<StrategyInputRolesV1, String> {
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
            bundle_id: self.bundle_id.to_string(),
            bundle_content_hash: self.bundle_content_hash.to_string(),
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
    let mut analysis = RoleAnalysis::new(request, reference_ids, bundle_id, bundle_content_hash);
    match materialize_computed_field_specs(
        &request.strategy.decision_plan.computed_fields,
        &request.workflow.resolved_parameters,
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
                .collect::<Vec<_>>();
            match DependencyPlan::from_specs(&market_fields, &initial_fields, &specs) {
                Ok(plan) => {
                    analysis.plan = Some(plan);
                    analysis.specs = specs;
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
    analysis.finish()
}

fn execution_fields() -> &'static [&'static str] {
    &["open", "high", "low", "close", "volume"]
}

fn normalize(value: &str) -> String {
    value.trim().to_lowercase()
}

fn condition_is_pure_calendar(value: &Value) -> bool {
    let Some(object) = value.as_object() else {
        return false;
    };
    if object.is_empty() {
        return true;
    }
    let calendar_keys = ["op", "all", "any", "nodes", "not", "node"];
    if object
        .keys()
        .any(|key| !calendar_keys.contains(&key.as_str()))
    {
        return false;
    }
    if let Some(op) = object.get("op").and_then(Value::as_str) {
        if !op.starts_with("calendar.") {
            return false;
        }
        return ["all", "any", "nodes"].iter().all(|key| {
            object
                .get(*key)
                .and_then(Value::as_array)
                .is_none_or(|children| children.iter().all(condition_is_pure_calendar))
        }) && ["not", "node"]
            .iter()
            .all(|key| object.get(*key).is_none_or(condition_is_pure_calendar));
    }
    let structural = ["all", "any", "nodes", "not", "node"];
    if object.keys().any(|key| !structural.contains(&key.as_str())) {
        return false;
    }
    object.iter().all(|(key, child)| match key.as_str() {
        "all" | "any" | "nodes" => child
            .as_array()
            .is_some_and(|children| children.iter().all(condition_is_pure_calendar)),
        "not" | "node" => condition_is_pure_calendar(child),
        _ => false,
    })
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
