use crate::engine_request::{
    EngineRequestV2, EvaluationStartModeV1, ExternalFeatureAlignmentPolicyV1,
};
use crate::market_data_kernel::MarketDataBundleV3;
use crate::runtime_input_roles::analyze_strategy_input_roles;
use crate::runtime_market_data_view::RuntimeMarketDataBundle;
use crate::runtime_projection_interval::{
    plan_projection_interval, BatchProjectionIntervalPlanV1, ProjectionIntervalPlanV1,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;

pub(crate) const PROJECTION_ADMISSION_SCHEMA_VERSION: &str = "projection_admission.v1";
pub(crate) const PROJECTION_ADMISSION_CONTRACT_ID: &str = "lo2cin4bt.projection_admission.v1";
pub(crate) const EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION: &str = "effective_scoring_context.v1";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionAdmissionDiagnosticV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub planner_schema_version: String,
    pub planner_identity_hash: String,
    pub request_hash: String,
    pub bundle_id: String,
    pub bundle_content_hash: String,
    pub coverage_facts_hash: String,
    pub roles_identity_hash: String,
    pub requested_start: String,
    pub requested_end: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_projection_start: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub proposed_projection_end: Option<String>,
    pub strict_coverage_status: String,
    pub unresolved_expectation_ids: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct ProjectionAdmissionV1 {
    pub diagnostic: ProjectionAdmissionDiagnosticV1,
    plan: ProjectionIntervalPlanV1,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct EffectiveScoringContextV1 {
    pub schema_version: String,
    pub request_hash: String,
    pub bundle_id: String,
    pub bundle_content_hash: String,
    pub coverage_facts_hash: String,
    pub roles_identity_hash: String,
    pub planner_identity_hash: String,
    pub requested_start: String,
    pub requested_end: String,
    pub effective_score_start: String,
    pub effective_score_end: String,
    pub history_start: String,
    pub mode: EvaluationStartModeV1,
    pub computation_start: String,
    pub removed_leading: Vec<crate::runtime_projection_interval::ProjectionBoundaryRemovalV1>,
    pub removed_trailing: Vec<crate::runtime_projection_interval::ProjectionBoundaryRemovalV1>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub batch_plan_hash: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub common_effective_score_start: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub common_effective_score_end: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate_proposed_score_start: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub candidate_proposed_score_end: Option<String>,
}

impl EffectiveScoringContextV1 {
    pub(crate) fn cache_identity(&self) -> Result<String, String> {
        let bytes = serde_jcs::to_vec(self).map_err(|error| {
            format!("effective scoring context canonicalization failed: {error}")
        })?;
        Ok(format!("{:x}", Sha256::digest(bytes)))
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ProjectionAdmissionError {
    EmptyRequiredOverlap(String),
    RequiredInternalGap(String),
    EffectiveWindowRequired(String),
    Unsupported(String),
}

pub(crate) fn projection_admission_required(request: &EngineRequestV2) -> bool {
    request
        .data_requirements
        .external_features
        .iter()
        .any(|feature| {
            feature.alignment.policy_version == ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
        })
}

fn diagnostic(plan: &ProjectionIntervalPlanV1) -> ProjectionAdmissionDiagnosticV1 {
    ProjectionAdmissionDiagnosticV1 {
        schema_version: PROJECTION_ADMISSION_SCHEMA_VERSION.to_string(),
        contract_id: PROJECTION_ADMISSION_CONTRACT_ID.to_string(),
        planner_schema_version: plan.schema_version.clone(),
        planner_identity_hash: plan.projection_interval_identity_hash.clone(),
        request_hash: plan.request_hash.clone(),
        bundle_id: plan.bundle_id.clone(),
        bundle_content_hash: plan.bundle_content_hash.clone(),
        coverage_facts_hash: plan.coverage_facts_hash.clone(),
        roles_identity_hash: plan.roles_identity_hash.clone(),
        requested_start: plan.requested_start.clone(),
        requested_end: plan.requested_end.clone(),
        proposed_projection_start: plan.proposed_projection_start.clone(),
        proposed_projection_end: plan.proposed_projection_end.clone(),
        strict_coverage_status: plan.strict_coverage_status.clone(),
        unresolved_expectation_ids: plan.unresolved_expectation_ids.clone(),
    }
}

fn plan_from_validated_sealed_inputs(
    request: &EngineRequestV2,
    runtime_bundle: &RuntimeMarketDataBundle,
    sealed_bundle: &MarketDataBundleV3,
) -> Result<ProjectionIntervalPlanV1, ProjectionAdmissionError> {
    let facts = runtime_bundle
        .build_coverage_facts(&request.request_hash, sealed_bundle)
        .map_err(ProjectionAdmissionError::Unsupported)?;
    let reference_ids = sealed_bundle
        .reference_streams
        .iter()
        .map(|stream| stream.feature_id.clone())
        .collect::<BTreeSet<_>>();
    let roles = analyze_strategy_input_roles(
        request,
        &reference_ids,
        &sealed_bundle.bundle_id,
        &sealed_bundle.seal.content_hash,
    )
    .map_err(ProjectionAdmissionError::Unsupported)?;
    plan_projection_interval(request, &facts, &roles).map_err(|error| {
        ProjectionAdmissionError::Unsupported(format!("projection admission unsupported: {error}"))
    })
}

fn derive_projection_admission_with_trim_policy(
    request: &EngineRequestV2,
    runtime_bundle: &RuntimeMarketDataBundle,
    sealed_bundle: &MarketDataBundleV3,
    allow_effective_window: bool,
) -> Result<ProjectionAdmissionV1, ProjectionAdmissionError> {
    let plan = plan_from_validated_sealed_inputs(request, runtime_bundle, sealed_bundle)?;
    if plan.strict_coverage_status == "empty_required_overlap" {
        return Err(ProjectionAdmissionError::EmptyRequiredOverlap(format!(
            "projection_empty_required_overlap: requested={}..{}",
            plan.requested_start, plan.requested_end
        )));
    }
    if let Some(gap) = plan.internal_projection_gaps.first() {
        return Err(ProjectionAdmissionError::RequiredInternalGap(format!(
            "projection_required_internal_gap: {}:{}:{}",
            gap.stream_id,
            gap.session_label,
            gap.reason.as_deref().unwrap_or("unspecified")
        )));
    }
    let boundary_trimmed = plan.proposed_projection_start.as_deref()
        != Some(plan.requested_start.as_str())
        || plan.proposed_projection_end.as_deref() != Some(plan.requested_end.as_str());
    if boundary_trimmed && !allow_effective_window {
        return Err(ProjectionAdmissionError::EffectiveWindowRequired(format!(
            "projection_effective_window_required: requested={}..{} proposed={}..{}",
            plan.requested_start,
            plan.requested_end,
            plan.proposed_projection_start
                .as_deref()
                .unwrap_or("<none>"),
            plan.proposed_projection_end.as_deref().unwrap_or("<none>")
        )));
    }
    Ok(ProjectionAdmissionV1 {
        diagnostic: diagnostic(&plan),
        plan,
    })
}

pub(crate) fn derive_projection_admission(
    request: &EngineRequestV2,
    runtime_bundle: &RuntimeMarketDataBundle,
    sealed_bundle: &MarketDataBundleV3,
) -> Result<ProjectionAdmissionV1, ProjectionAdmissionError> {
    derive_projection_admission_with_trim_policy(request, runtime_bundle, sealed_bundle, false)
}

pub(crate) fn derive_single_projection_admission(
    request: &EngineRequestV2,
    runtime_bundle: &RuntimeMarketDataBundle,
    sealed_bundle: &MarketDataBundleV3,
) -> Result<ProjectionAdmissionV1, ProjectionAdmissionError> {
    if request.data_requirements.evaluation_policy.is_none() || request.workflow.window.is_none() {
        return derive_projection_admission_with_trim_policy(
            request,
            runtime_bundle,
            sealed_bundle,
            false,
        );
    }
    derive_projection_admission_with_trim_policy(request, runtime_bundle, sealed_bundle, true)
}

pub(crate) fn derive_effective_scoring_context(
    request: &EngineRequestV2,
    admission: &ProjectionAdmissionV1,
) -> Result<Option<EffectiveScoringContextV1>, String> {
    let Some(policy) = request.data_requirements.evaluation_policy.as_ref() else {
        return Ok(None);
    };
    let Some(window) = request.workflow.window.as_ref() else {
        return Ok(None);
    };
    let effective_score_start = admission
        .plan
        .proposed_projection_start
        .clone()
        .ok_or_else(|| {
            "effective scoring context requires a proposed projection start".to_string()
        })?;
    let effective_score_end = admission
        .plan
        .proposed_projection_end
        .clone()
        .ok_or_else(|| {
            "effective scoring context requires a proposed projection end".to_string()
        })?;
    let computation_start = match policy.start_mode {
        EvaluationStartModeV1::ColdStart => effective_score_start.clone(),
        EvaluationStartModeV1::Prehistory => window.history_start.clone(),
    };
    Ok(Some(EffectiveScoringContextV1 {
        schema_version: EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
        request_hash: admission.plan.request_hash.clone(),
        bundle_id: admission.plan.bundle_id.clone(),
        bundle_content_hash: admission.plan.bundle_content_hash.clone(),
        coverage_facts_hash: admission.plan.coverage_facts_hash.clone(),
        roles_identity_hash: admission.plan.roles_identity_hash.clone(),
        planner_identity_hash: admission.plan.projection_interval_identity_hash.clone(),
        requested_start: admission.plan.requested_start.clone(),
        requested_end: admission.plan.requested_end.clone(),
        effective_score_start,
        effective_score_end,
        history_start: window.history_start.clone(),
        mode: policy.start_mode,
        computation_start,
        removed_leading: admission.plan.removed_leading.clone(),
        removed_trailing: admission.plan.removed_trailing.clone(),
        batch_plan_hash: None,
        common_effective_score_start: None,
        common_effective_score_end: None,
        candidate_proposed_score_start: None,
        candidate_proposed_score_end: None,
    }))
}

pub(crate) fn admission_from_projection_plan(
    plan: ProjectionIntervalPlanV1,
) -> ProjectionAdmissionV1 {
    ProjectionAdmissionV1 {
        diagnostic: diagnostic(&plan),
        plan,
    }
}

pub(crate) fn derive_batch_effective_scoring_context(
    request: &EngineRequestV2,
    candidate_plan: &ProjectionIntervalPlanV1,
    common_plan: &BatchProjectionIntervalPlanV1,
) -> Result<Option<EffectiveScoringContextV1>, String> {
    let Some(policy) = request.data_requirements.evaluation_policy.as_ref() else {
        return Ok(None);
    };
    let Some(window) = request.workflow.window.as_ref() else {
        return Ok(None);
    };
    let effective_score_start = common_plan
        .proposed_projection_start
        .clone()
        .ok_or_else(|| "batch effective scoring context requires a common start".to_string())?;
    let effective_score_end = common_plan
        .proposed_projection_end
        .clone()
        .ok_or_else(|| "batch effective scoring context requires a common end".to_string())?;
    let computation_start = match policy.start_mode {
        EvaluationStartModeV1::ColdStart => effective_score_start.clone(),
        EvaluationStartModeV1::Prehistory => window.history_start.clone(),
    };
    Ok(Some(EffectiveScoringContextV1 {
        schema_version: EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
        request_hash: candidate_plan.request_hash.clone(),
        bundle_id: candidate_plan.bundle_id.clone(),
        bundle_content_hash: candidate_plan.bundle_content_hash.clone(),
        coverage_facts_hash: candidate_plan.coverage_facts_hash.clone(),
        roles_identity_hash: candidate_plan.roles_identity_hash.clone(),
        planner_identity_hash: common_plan.projection_interval_identity_hash.clone(),
        requested_start: candidate_plan.requested_start.clone(),
        requested_end: candidate_plan.requested_end.clone(),
        effective_score_start,
        effective_score_end,
        history_start: window.history_start.clone(),
        mode: policy.start_mode,
        computation_start,
        removed_leading: candidate_plan.removed_leading.clone(),
        removed_trailing: candidate_plan.removed_trailing.clone(),
        batch_plan_hash: Some(common_plan.batch_plan_hash.clone()),
        common_effective_score_start: common_plan.proposed_projection_start.clone(),
        common_effective_score_end: common_plan.proposed_projection_end.clone(),
        candidate_proposed_score_start: candidate_plan.proposed_projection_start.clone(),
        candidate_proposed_score_end: candidate_plan.proposed_projection_end.clone(),
    }))
}

fn insert_diagnostic(
    result: &mut Value,
    diagnostic: &ProjectionAdmissionDiagnosticV1,
) -> Result<(), String> {
    result
        .as_object_mut()
        .ok_or_else(|| "projection admission result must be an object".to_string())?
        .insert(
            "projection_admission".to_string(),
            serde_json::to_value(diagnostic).map_err(|error| {
                format!("projection admission diagnostic serialization failed: {error}")
            })?,
        );
    Ok(())
}

pub(crate) fn attach_single_effective_scoring_context(
    result: &mut Value,
    context: Option<&EffectiveScoringContextV1>,
) -> Result<(), String> {
    let Some(context) = context else {
        return Ok(());
    };
    let context_value = serde_json::to_value(context)
        .map_err(|error| format!("effective scoring context serialization failed: {error}"))?;
    if let Some(candidates) = result.get_mut("results").and_then(Value::as_array_mut) {
        let candidate = candidates
            .first_mut()
            .ok_or_else(|| "single effective scoring context result is empty".to_string())?;
        candidate
            .as_object_mut()
            .ok_or_else(|| "effective scoring context result must be an object".to_string())?
            .insert(
                EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
                context_value,
            );
    } else {
        result
            .as_object_mut()
            .ok_or_else(|| "effective scoring context result must be an object".to_string())?
            .insert(
                EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
                context_value,
            );
    }
    Ok(())
}

pub(crate) fn attach_batch_effective_scoring_contexts(
    result: &mut Value,
    requests: &[EngineRequestV2],
    contexts: &[Option<EffectiveScoringContextV1>],
) -> Result<(), String> {
    if requests.len() != contexts.len() {
        return Err(
            "batch effective scoring context cardinality does not match requests".to_string(),
        );
    }
    let insert = |candidate: &mut Value,
                  context: Option<&EffectiveScoringContextV1>|
     -> Result<(), String> {
        let Some(context) = context else {
            return Ok(());
        };
        candidate
            .as_object_mut()
            .ok_or_else(|| "batch effective scoring context result must be an object".to_string())?
            .insert(
                EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
                serde_json::to_value(context).map_err(|error| {
                    format!("batch effective scoring context serialization failed: {error}")
                })?,
            );
        Ok(())
    };
    match result.get("execution_mode").and_then(Value::as_str) {
        Some("grouped") => {
            let candidates = result
                .get_mut("result")
                .and_then(|summary| summary.get_mut("results"))
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    "grouped effective scoring context result is missing candidates".to_string()
                })?;
            if candidates.len() != requests.len() {
                return Err(
                    "grouped effective scoring context cardinality does not match requests"
                        .to_string(),
                );
            }
            for candidate in candidates {
                let candidate_id = candidate
                    .get("candidate_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        "grouped effective scoring context candidate_id is missing".to_string()
                    })?;
                let index = requests
                    .iter()
                    .position(|request| request.strategy.strategy_id == candidate_id)
                    .ok_or_else(|| {
                        format!(
                            "grouped effective scoring context unknown candidate: {candidate_id}"
                        )
                    })?;
                insert(candidate, contexts[index].as_ref())?;
            }
            Ok(())
        }
        Some("sequential") => {
            let wrappers = result
                .get_mut("results")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    "sequential effective scoring context result is missing candidates".to_string()
                })?;
            if wrappers.len() != requests.len() {
                return Err(
                    "sequential effective scoring context cardinality does not match requests"
                        .to_string(),
                );
            }
            for wrapper in wrappers {
                let strategy_id = wrapper
                    .get("strategy_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        "sequential effective scoring context strategy_id is missing".to_string()
                    })?;
                let index = requests
                    .iter()
                    .position(|request| request.strategy.strategy_id == strategy_id)
                    .ok_or_else(|| {
                        format!(
                            "sequential effective scoring context unknown strategy: {strategy_id}"
                        )
                    })?;
                let execution_result = wrapper.get_mut("result").ok_or_else(|| {
                    "sequential effective scoring context result is missing".to_string()
                })?;
                insert(execution_result, contexts[index].as_ref())?;
            }
            Ok(())
        }
        _ => Err("effective scoring context result has an unknown execution_mode".to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::runtime_projection_interval::ProjectionBoundaryRemovalV1;

    fn context() -> EffectiveScoringContextV1 {
        EffectiveScoringContextV1 {
            schema_version: EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION.to_string(),
            request_hash: "request-hash".to_string(),
            bundle_id: "bundle-id".to_string(),
            bundle_content_hash: "bundle-content-hash".to_string(),
            coverage_facts_hash: "coverage-facts-hash".to_string(),
            roles_identity_hash: "roles-hash".to_string(),
            planner_identity_hash: "planner-hash".to_string(),
            requested_start: "2024-03-08".to_string(),
            requested_end: "2024-07-08".to_string(),
            effective_score_start: "2024-03-11".to_string(),
            effective_score_end: "2024-07-05".to_string(),
            history_start: "2024-03-08".to_string(),
            mode: EvaluationStartModeV1::ColdStart,
            computation_start: "2024-03-11".to_string(),
            removed_leading: vec![ProjectionBoundaryRemovalV1 {
                session_label: "2024-03-08".to_string(),
                reason: "outside_required_common_overlap".to_string(),
            }],
            removed_trailing: vec![ProjectionBoundaryRemovalV1 {
                session_label: "2024-07-08".to_string(),
                reason: "outside_required_common_overlap".to_string(),
            }],
            batch_plan_hash: None,
            common_effective_score_start: None,
            common_effective_score_end: None,
            candidate_proposed_score_start: None,
            candidate_proposed_score_end: None,
        }
    }

    #[test]
    fn effective_context_cache_identity_is_deterministic_and_sensitive() {
        let original = context();
        assert_eq!(
            original.cache_identity().unwrap(),
            original.cache_identity().unwrap()
        );
        let mut changed = original.clone();
        changed.effective_score_start = "2024-03-12".to_string();
        assert_ne!(
            original.cache_identity().unwrap(),
            changed.cache_identity().unwrap()
        );
        let mut changed_mode = original.clone();
        changed_mode.mode = EvaluationStartModeV1::Prehistory;
        assert_ne!(
            original.cache_identity().unwrap(),
            changed_mode.cache_identity().unwrap()
        );
        let mut changed_history = original.clone();
        changed_history.history_start = "2024-03-07".to_string();
        assert_ne!(
            original.cache_identity().unwrap(),
            changed_history.cache_identity().unwrap()
        );
        let mut changed_request = original.clone();
        changed_request.request_hash = "other-request-hash".to_string();
        assert_ne!(
            original.cache_identity().unwrap(),
            changed_request.cache_identity().unwrap()
        );
        let mut changed_roles = original.clone();
        changed_roles.roles_identity_hash = "other-roles-hash".to_string();
        assert_ne!(
            original.cache_identity().unwrap(),
            changed_roles.cache_identity().unwrap()
        );
        let value = serde_json::to_value(&original).unwrap();
        assert_eq!(
            value["schema_version"],
            EFFECTIVE_SCORING_CONTEXT_SCHEMA_VERSION
        );
        assert_eq!(value["requested_start"], "2024-03-08");
        assert_eq!(value["effective_score_start"], "2024-03-11");
    }
}

pub(crate) fn attach_projection_admission_diagnostics(
    result: &mut Value,
    requests: &[EngineRequestV2],
    admissions: &[Option<ProjectionAdmissionV1>],
    batch: bool,
) -> Result<(), String> {
    if requests.len() != admissions.len() {
        return Err("projection admission cardinality does not match requests".to_string());
    }
    if !batch {
        let admission = admissions
            .first()
            .ok_or_else(|| "single projection admission requires one request".to_string())?;
        let Some(admission) = admission.as_ref() else {
            return Ok(());
        };
        if let Some(candidates) = result.get_mut("results").and_then(Value::as_array_mut) {
            if candidates.len() != 1 {
                return Err(
                    "single projection admission result has unexpected candidate count".to_string(),
                );
            }
            return insert_diagnostic(&mut candidates[0], &admission.diagnostic);
        }
        return insert_diagnostic(result, &admission.diagnostic);
    }
    match result.get("execution_mode").and_then(Value::as_str) {
        Some("grouped") => {
            let candidates = result
                .get_mut("result")
                .and_then(|summary| summary.get_mut("results"))
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    "grouped projection admission result is missing candidates".to_string()
                })?;
            if candidates.len() != requests.len() {
                return Err(
                    "grouped projection admission cardinality does not match requests".to_string(),
                );
            }
            for candidate in candidates {
                let candidate_id = candidate
                    .get("candidate_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        "grouped projection admission candidate_id is missing".to_string()
                    })?;
                let index = requests
                    .iter()
                    .position(|request| request.strategy.strategy_id == candidate_id)
                    .ok_or_else(|| {
                        format!("grouped projection admission unknown candidate: {candidate_id}")
                    })?;
                if let Some(admission) = admissions[index].as_ref() {
                    insert_diagnostic(candidate, &admission.diagnostic)?;
                }
            }
            Ok(())
        }
        Some("sequential") => {
            let wrappers = result
                .get_mut("results")
                .and_then(Value::as_array_mut)
                .ok_or_else(|| {
                    "sequential projection admission result is missing candidates".to_string()
                })?;
            if wrappers.len() != requests.len() {
                return Err(
                    "sequential projection admission cardinality does not match requests"
                        .to_string(),
                );
            }
            for wrapper in wrappers {
                let strategy_id = wrapper
                    .get("strategy_id")
                    .and_then(Value::as_str)
                    .ok_or_else(|| {
                        "sequential projection admission strategy_id is missing".to_string()
                    })?;
                let index = requests
                    .iter()
                    .position(|request| request.strategy.strategy_id == strategy_id)
                    .ok_or_else(|| {
                        format!("sequential projection admission unknown strategy: {strategy_id}")
                    })?;
                let execution_result = wrapper.get_mut("result").ok_or_else(|| {
                    "sequential projection admission result is missing".to_string()
                })?;
                if let Some(admission) = admissions[index].as_ref() {
                    insert_diagnostic(execution_result, &admission.diagnostic)?;
                }
            }
            Ok(())
        }
        _ => Err("projection admission result has an unknown execution_mode".to_string()),
    }
}
