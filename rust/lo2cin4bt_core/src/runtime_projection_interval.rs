//! Deterministic required-input projection interval planning.
//!
//! This module consumes only validated sealed coverage facts and the sealed
//! route-role analysis. It does not infer cadence, publication deadlines,
//! indicator readiness, accounting state, or holiday policy.

use crate::engine_request::EngineRequestV2;
use crate::runtime_coverage::{CoverageDecisionFactV1, RuntimeCoverageFactsV1};
use crate::runtime_input_roles::StrategyInputRolesV1;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

pub(crate) const PROJECTION_INTERVAL_PLAN_SCHEMA_VERSION: &str = "projection_interval_plan.v1";
pub(crate) const PROJECTION_INTERVAL_PLAN_CONTRACT_ID: &str =
    "lo2cin4bt.projection_interval_plan.v1";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionBoundaryRemovalV1 {
    pub session_label: String,
    pub reason: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionGapV1 {
    pub stream_id: String,
    pub session_label: String,
    pub projection_status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProjectionIntervalPlanV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub request_hash: String,
    pub bundle_id: String,
    pub bundle_content_hash: String,
    pub coverage_facts_hash: String,
    pub roles_identity_hash: String,
    pub requested_start: String,
    pub requested_end: String,
    pub required_input_ids: Vec<String>,
    pub proposed_projection_start: Option<String>,
    pub proposed_projection_end: Option<String>,
    pub removed_leading: Vec<ProjectionBoundaryRemovalV1>,
    pub removed_trailing: Vec<ProjectionBoundaryRemovalV1>,
    pub internal_projection_gaps: Vec<ProjectionGapV1>,
    pub unresolved_expectation_ids: Vec<String>,
    pub strict_coverage_status: String,
    pub diagnostics: Vec<String>,
    pub projection_interval_identity_hash: String,
}

impl ProjectionIntervalPlanV1 {
    pub(crate) fn finalize(mut self) -> Result<Self, String> {
        self.projection_interval_identity_hash.clear();
        let mut value = serde_json::to_value(&self)
            .map_err(|error| format!("projection interval plan serialization failed: {error}"))?;
        value
            .as_object_mut()
            .ok_or_else(|| "projection interval plan is not an object".to_string())?
            .remove("projection_interval_identity_hash");
        let bytes = serde_jcs::to_vec(&value).map_err(|error| {
            format!("projection interval plan canonicalization failed: {error}")
        })?;
        self.projection_interval_identity_hash = format!("{:x}", Sha256::digest(bytes));
        Ok(self)
    }
}

fn labels_for_request(
    request: &EngineRequestV2,
    grid: &[CoverageDecisionFactV1],
) -> Result<Vec<String>, String> {
    let Some(window) = request.workflow.window.as_ref() else {
        if grid.is_empty() {
            return Err("missing_requested_window: sealed execution grid is empty".to_string());
        }
        return Ok(grid.iter().map(|fact| fact.session_label.clone()).collect());
    };
    let start = window.start.get(..10).unwrap_or(window.start.as_str());
    let end = window.end.get(..10).unwrap_or(window.end.as_str());
    let labels = grid
        .iter()
        .filter(|fact| fact.session_label.as_str() >= start && fact.session_label.as_str() <= end)
        .map(|fact| fact.session_label.clone())
        .collect::<Vec<_>>();
    if labels.is_empty() {
        return Err(format!(
            "missing_requested_window: no sealed execution session lies in {}..{}",
            window.start, window.end
        ));
    }
    Ok(labels)
}

pub(crate) fn requested_projection_labels_for_request(
    request: &EngineRequestV2,
    grid: &[CoverageDecisionFactV1],
) -> Result<Vec<String>, String> {
    labels_for_request(request, grid)
}

fn record_map<'a>(
    stream_id: &str,
    records: &'a [CoverageDecisionFactV1],
) -> Result<BTreeMap<&'a str, &'a CoverageDecisionFactV1>, String> {
    let mut map = BTreeMap::new();
    for record in records {
        if map.insert(record.session_label.as_str(), record).is_some() {
            return Err(format!(
                "duplicate required projection label: {stream_id}:{}",
                record.session_label
            ));
        }
    }
    Ok(map)
}

fn boundary_reason(stream_id: &str, record: Option<&CoverageDecisionFactV1>) -> String {
    match record {
        Some(record) if record.projection_status == "usable" => {
            format!("{stream_id}:outside_required_common_overlap")
        }
        Some(record) => format!(
            "{stream_id}:{}{}",
            record.projection_status,
            record
                .reason
                .as_deref()
                .map(|reason| format!(":{reason}"))
                .unwrap_or_default()
        ),
        None => format!("{stream_id}:missing_required_projection_fact"),
    }
}

fn plan_with_required_ids_and_labels(
    request_hash: &str,
    facts: &RuntimeCoverageFactsV1,
    roles: &StrategyInputRolesV1,
    required_reference_ids: &BTreeSet<String>,
    requested_labels: Vec<String>,
) -> Result<ProjectionIntervalPlanV1, String> {
    if facts.request_hash != request_hash || roles.request_hash != request_hash {
        return Err("projection interval identity mismatch: request_hash".to_string());
    }
    if facts.bundle_id != roles.bundle_id || facts.bundle_content_hash != roles.bundle_content_hash
    {
        return Err("projection interval identity mismatch: sealed bundle".to_string());
    }
    if roles.analysis_status != "supported" {
        return Err(format!(
            "projection interval roles unsupported: {}",
            roles.diagnostics.join("; ")
        ));
    }
    if facts.execution_decision_grid.is_empty() {
        return Err("missing_requested_window: execution grid is empty".to_string());
    }
    let mut required_input_ids = vec![facts.execution_stream_id.clone()];
    required_input_ids.extend(required_reference_ids.iter().cloned());
    required_input_ids.sort();
    required_input_ids.dedup();

    let mut required_maps = Vec::with_capacity(required_input_ids.len());
    for stream_id in &required_input_ids {
        let stream = facts
            .streams
            .get(stream_id)
            .ok_or_else(|| format!("required sealed input stream is missing: {stream_id}"))?;
        let map = record_map(stream_id, &stream.records)?;
        required_maps.push((stream_id.clone(), map));
    }

    let mut first = 0usize;
    let mut last = requested_labels.len().saturating_sub(1);
    for (stream_id, records) in &required_maps {
        let usable = requested_labels
            .iter()
            .enumerate()
            .filter(|(_, label)| {
                records
                    .get(label.as_str())
                    .is_some_and(|record| record.projection_status == "usable")
            })
            .map(|(index, _)| index)
            .collect::<Vec<_>>();
        let Some(stream_first) = usable.first().copied() else {
            return Ok(ProjectionIntervalPlanV1 {
                schema_version: PROJECTION_INTERVAL_PLAN_SCHEMA_VERSION.to_string(),
                contract_id: PROJECTION_INTERVAL_PLAN_CONTRACT_ID.to_string(),
                request_hash: facts.request_hash.clone(),
                bundle_id: facts.bundle_id.clone(),
                bundle_content_hash: facts.bundle_content_hash.clone(),
                coverage_facts_hash: facts.coverage_facts_hash.clone(),
                roles_identity_hash: roles.roles_identity_hash.clone(),
                requested_start: requested_labels.first().cloned().unwrap_or_default(),
                requested_end: requested_labels.last().cloned().unwrap_or_default(),
                required_input_ids,
                proposed_projection_start: None,
                proposed_projection_end: None,
                removed_leading: Vec::new(),
                removed_trailing: Vec::new(),
                internal_projection_gaps: Vec::new(),
                unresolved_expectation_ids: Vec::new(),
                strict_coverage_status: "empty_required_overlap".to_string(),
                diagnostics: vec![format!(
                    "required stream has no usable requested observation: {stream_id}"
                )],
                projection_interval_identity_hash: String::new(),
            }
            .finalize()?);
        };
        first = first.max(stream_first);
        last = last.min(usable.last().copied().unwrap_or(stream_first));
    }

    let mut removed_leading = Vec::new();
    let mut removed_trailing = Vec::new();
    if first <= last {
        for (index, label) in requested_labels.iter().enumerate() {
            if index < first {
                let reason = required_maps
                    .iter()
                    .map(|(stream_id, records)| {
                        boundary_reason(stream_id, records.get(label.as_str()).copied())
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                removed_leading.push(ProjectionBoundaryRemovalV1 {
                    session_label: label.clone(),
                    reason,
                });
            } else if index > last {
                let reason = required_maps
                    .iter()
                    .map(|(stream_id, records)| {
                        boundary_reason(stream_id, records.get(label.as_str()).copied())
                    })
                    .collect::<Vec<_>>()
                    .join(",");
                removed_trailing.push(ProjectionBoundaryRemovalV1 {
                    session_label: label.clone(),
                    reason,
                });
            }
        }
    }

    let mut internal_projection_gaps = Vec::new();
    let mut unresolved_expectation_ids = Vec::new();
    if first <= last {
        for label in &requested_labels[first..=last] {
            for (stream_id, records) in &required_maps {
                let record = records.get(label.as_str()).ok_or_else(|| {
                    format!("required stream {stream_id} has no fact for session {label}")
                })?;
                if record.projection_status != "usable" {
                    internal_projection_gaps.push(ProjectionGapV1 {
                        stream_id: stream_id.clone(),
                        session_label: label.clone(),
                        projection_status: record.projection_status.clone(),
                        reason: record.reason.clone(),
                    });
                }
                if record.expectation_status != "verified" {
                    unresolved_expectation_ids.push(format!("{stream_id}:{label}"));
                }
            }
        }
    }
    let (proposed_projection_start, proposed_projection_end) = if first <= last {
        (
            requested_labels.get(first).cloned(),
            requested_labels.get(last).cloned(),
        )
    } else {
        (None, None)
    };
    let strict_coverage_status = if first > last {
        "empty_required_overlap"
    } else if !internal_projection_gaps.is_empty() {
        "blocked_required_projection_gap"
    } else if !unresolved_expectation_ids.is_empty() {
        "unverified_expectations"
    } else {
        "strict_coverage_pass"
    };
    let mut diagnostics = Vec::new();
    if !internal_projection_gaps.is_empty() {
        diagnostics.push(
            "required projection gaps are hard blockers; no shortened interval was selected"
                .to_string(),
        );
    }
    if !unresolved_expectation_ids.is_empty() {
        diagnostics.push("observation expectation is not verified by sealed authority".to_string());
    }
    ProjectionIntervalPlanV1 {
        schema_version: PROJECTION_INTERVAL_PLAN_SCHEMA_VERSION.to_string(),
        contract_id: PROJECTION_INTERVAL_PLAN_CONTRACT_ID.to_string(),
        request_hash: facts.request_hash.clone(),
        bundle_id: facts.bundle_id.clone(),
        bundle_content_hash: facts.bundle_content_hash.clone(),
        coverage_facts_hash: facts.coverage_facts_hash.clone(),
        roles_identity_hash: roles.roles_identity_hash.clone(),
        requested_start: requested_labels.first().cloned().unwrap_or_default(),
        requested_end: requested_labels.last().cloned().unwrap_or_default(),
        required_input_ids,
        proposed_projection_start,
        proposed_projection_end,
        removed_leading,
        removed_trailing,
        internal_projection_gaps,
        unresolved_expectation_ids,
        strict_coverage_status: strict_coverage_status.to_string(),
        diagnostics,
        projection_interval_identity_hash: String::new(),
    }
    .finalize()
}

fn plan_with_required_ids(
    request: &EngineRequestV2,
    facts: &RuntimeCoverageFactsV1,
    roles: &StrategyInputRolesV1,
    required_reference_ids: &BTreeSet<String>,
) -> Result<ProjectionIntervalPlanV1, String> {
    let requested_labels = labels_for_request(request, &facts.execution_decision_grid)?;
    plan_with_required_ids_and_labels(
        &request.request_hash,
        facts,
        roles,
        required_reference_ids,
        requested_labels,
    )
}

pub(crate) fn plan_projection_interval(
    request: &EngineRequestV2,
    facts: &RuntimeCoverageFactsV1,
    roles: &StrategyInputRolesV1,
) -> Result<ProjectionIntervalPlanV1, String> {
    let required = roles
        .required_reference_ids
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    plan_with_required_ids(request, facts, roles, &required)
}

pub(crate) fn plan_projection_interval_for_labels(
    facts: &RuntimeCoverageFactsV1,
    roles: &StrategyInputRolesV1,
    requested_labels: Vec<String>,
) -> Result<ProjectionIntervalPlanV1, String> {
    if facts.request_hash != roles.request_hash {
        return Err("projection interval identity mismatch: request_hash".to_string());
    }
    if facts.bundle_id != roles.bundle_id || facts.bundle_content_hash != roles.bundle_content_hash
    {
        return Err("projection interval identity mismatch: sealed bundle".to_string());
    }
    let required = roles
        .required_reference_ids
        .iter()
        .cloned()
        .collect::<BTreeSet<_>>();
    plan_with_required_ids_and_labels(
        &facts.request_hash,
        facts,
        roles,
        &required,
        requested_labels,
    )
}

#[allow(dead_code)]
pub(crate) fn plan_projection_interval_union(
    request: &EngineRequestV2,
    facts: &RuntimeCoverageFactsV1,
    role_reports: &[StrategyInputRolesV1],
) -> Result<ProjectionIntervalPlanV1, String> {
    let requested_labels = labels_for_request(request, &facts.execution_decision_grid)?;
    plan_projection_interval_union_for_labels(facts, role_reports, requested_labels)
}

pub(crate) fn plan_projection_interval_union_for_labels(
    facts: &RuntimeCoverageFactsV1,
    role_reports: &[StrategyInputRolesV1],
    requested_labels: Vec<String>,
) -> Result<ProjectionIntervalPlanV1, String> {
    let first = role_reports
        .first()
        .ok_or_else(|| "projection interval union requires at least one request".to_string())?;
    let mut required = BTreeSet::new();
    for roles in role_reports {
        if roles.request_hash != facts.request_hash
            || roles.bundle_id != facts.bundle_id
            || roles.bundle_content_hash != facts.bundle_content_hash
        {
            return Err("projection interval union identity mismatch".to_string());
        }
        if roles.analysis_status != "supported" {
            return Err(format!(
                "projection interval union roles unsupported: {}",
                roles.diagnostics.join("; ")
            ));
        }
        required.extend(roles.required_reference_ids.iter().cloned());
    }
    plan_with_required_ids_and_labels(
        &facts.request_hash,
        facts,
        first,
        &required,
        requested_labels,
    )
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct BatchCandidateBindingIdentityV1 {
    pub request_hash: String,
    pub roles_identity_hash: String,
    pub coverage_facts_hash: String,
    pub required_reference_ids: Vec<String>,
    pub required_execution_fields: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct BatchProjectionIntervalPlanV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub bundle_id: String,
    pub bundle_content_hash: String,
    pub requested_start: String,
    pub requested_end: String,
    pub required_input_ids: Vec<String>,
    pub required_execution_fields: Vec<String>,
    pub proposed_projection_start: Option<String>,
    pub proposed_projection_end: Option<String>,
    pub removed_leading: Vec<ProjectionBoundaryRemovalV1>,
    pub removed_trailing: Vec<ProjectionBoundaryRemovalV1>,
    pub internal_projection_gaps: Vec<ProjectionGapV1>,
    pub unresolved_expectation_ids: Vec<String>,
    pub strict_coverage_status: String,
    pub candidate_identities: Vec<BatchCandidateBindingIdentityV1>,
    pub projection_interval_identity_hash: String,
    pub batch_plan_hash: String,
}

fn coverage_compatibility_signature(
    facts: &RuntimeCoverageFactsV1,
) -> Result<serde_json::Value, String> {
    let mut value = serde_json::to_value(facts)
        .map_err(|error| format!("batch coverage facts serialization failed: {error}"))?;
    let object = value
        .as_object_mut()
        .ok_or_else(|| "batch coverage facts must serialize as an object".to_string())?;
    object.remove("request_hash");
    object.remove("coverage_facts_hash");
    Ok(value)
}

pub(crate) fn plan_projection_interval_batch_union_for_labels(
    candidates: &[(&RuntimeCoverageFactsV1, &StrategyInputRolesV1)],
    requested_labels: Vec<String>,
) -> Result<BatchProjectionIntervalPlanV1, String> {
    let first = candidates
        .first()
        .ok_or_else(|| "batch projection interval requires at least one candidate".to_string())?;
    if requested_labels.is_empty()
        || requested_labels
            .windows(2)
            .any(|pair| pair[0].as_str() >= pair[1].as_str())
    {
        return Err(
            "batch projection interval requires strictly ordered requested labels".to_string(),
        );
    }
    let first_signature = coverage_compatibility_signature(first.0)?;
    let mut required_reference_ids = BTreeSet::new();
    let mut required_execution_fields = BTreeSet::new();
    let mut candidate_identities = Vec::with_capacity(candidates.len());
    for (facts, roles) in candidates {
        if facts.bundle_id != first.0.bundle_id
            || facts.bundle_content_hash != first.0.bundle_content_hash
            || roles.bundle_id != first.0.bundle_id
            || roles.bundle_content_hash != first.0.bundle_content_hash
        {
            return Err("batch projection interval conflicting sealed identity".to_string());
        }
        if coverage_compatibility_signature(facts)? != first_signature {
            return Err(
                "batch projection interval conflicting coverage or causal facts".to_string(),
            );
        }
        if roles.analysis_status != "supported" {
            return Err(format!(
                "batch projection interval roles unsupported: {}",
                roles.diagnostics.join("; ")
            ));
        }
        required_reference_ids.extend(roles.required_reference_ids.iter().cloned());
        required_execution_fields.extend(roles.required_execution_fields.iter().cloned());
        candidate_identities.push(BatchCandidateBindingIdentityV1 {
            request_hash: facts.request_hash.clone(),
            roles_identity_hash: roles.roles_identity_hash.clone(),
            coverage_facts_hash: facts.coverage_facts_hash.clone(),
            required_reference_ids: roles.required_reference_ids.clone(),
            required_execution_fields: roles.required_execution_fields.clone(),
        });
    }
    candidate_identities.sort_by(|left, right| {
        (
            &left.request_hash,
            &left.roles_identity_hash,
            &left.coverage_facts_hash,
        )
            .cmp(&(
                &right.request_hash,
                &right.roles_identity_hash,
                &right.coverage_facts_hash,
            ))
    });
    let common = plan_with_required_ids_and_labels(
        &first.0.request_hash,
        first.0,
        first.1,
        &required_reference_ids,
        requested_labels,
    )?;
    let mut common_identity = serde_json::to_value(&common)
        .map_err(|error| format!("batch common interval serialization failed: {error}"))?;
    let common_identity_object = common_identity
        .as_object_mut()
        .ok_or_else(|| "batch common interval must serialize as an object".to_string())?;
    common_identity_object.remove("request_hash");
    common_identity_object.remove("coverage_facts_hash");
    common_identity_object.remove("roles_identity_hash");
    common_identity_object.remove("projection_interval_identity_hash");
    let common_identity_bytes = serde_jcs::to_vec(&common_identity)
        .map_err(|error| format!("batch common interval canonicalization failed: {error}"))?;
    let common_identity_hash = format!("{:x}", Sha256::digest(common_identity_bytes));
    let mut plan = BatchProjectionIntervalPlanV1 {
        schema_version: "batch_projection_interval_plan.v1".to_string(),
        contract_id: "lo2cin4bt.batch_projection_interval_plan.v1".to_string(),
        bundle_id: common.bundle_id,
        bundle_content_hash: common.bundle_content_hash,
        requested_start: common.requested_start,
        requested_end: common.requested_end,
        required_input_ids: common.required_input_ids,
        required_execution_fields: required_execution_fields.into_iter().collect(),
        proposed_projection_start: common.proposed_projection_start,
        proposed_projection_end: common.proposed_projection_end,
        removed_leading: common.removed_leading,
        removed_trailing: common.removed_trailing,
        internal_projection_gaps: common.internal_projection_gaps,
        unresolved_expectation_ids: common.unresolved_expectation_ids,
        strict_coverage_status: common.strict_coverage_status,
        candidate_identities,
        projection_interval_identity_hash: common_identity_hash,
        batch_plan_hash: String::new(),
    };
    let mut value = serde_json::to_value(&plan)
        .map_err(|error| format!("batch projection plan serialization failed: {error}"))?;
    value
        .as_object_mut()
        .ok_or_else(|| "batch projection plan must serialize as an object".to_string())?
        .remove("batch_plan_hash");
    let bytes = serde_jcs::to_vec(&value)
        .map_err(|error| format!("batch projection plan canonicalization failed: {error}"))?;
    plan.batch_plan_hash = format!("{:x}", Sha256::digest(bytes));
    Ok(plan)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fact(label: &str, status: &str, expectation: &str) -> CoverageDecisionFactV1 {
        CoverageDecisionFactV1 {
            session_label: label.to_string(),
            decision_cutoff_timestamp: None,
            destination_open_timestamp: None,
            projection_status: status.to_string(),
            reason: (status != "usable").then(|| "fixture_gap".to_string()),
            selected_source_row_id: None,
            selected_event_timestamp: None,
            selected_available_timestamp: None,
            declared_max_age: None,
            observed_age_seconds: None,
            expectation_status: expectation.to_string(),
        }
    }

    fn fixture(
        execution: &[CoverageDecisionFactV1],
        reference: &[CoverageDecisionFactV1],
        required: &[&str],
        comparison: &[&str],
    ) -> (RuntimeCoverageFactsV1, StrategyInputRolesV1) {
        let mut streams = BTreeMap::new();
        streams.insert(
            "execution_1d".to_string(),
            crate::runtime_coverage::CoverageStreamFactsV1 {
                stream_role: "execution".to_string(),
                calendar_id: "TEST".to_string(),
                timezone: "UTC".to_string(),
                records: execution.to_vec(),
            },
        );
        streams.insert(
            "required_ref".to_string(),
            crate::runtime_coverage::CoverageStreamFactsV1 {
                stream_role: "reference".to_string(),
                calendar_id: "TEST".to_string(),
                timezone: "UTC".to_string(),
                records: reference.to_vec(),
            },
        );
        let facts = RuntimeCoverageFactsV1 {
            schema_version: "runtime_coverage_facts.v1".to_string(),
            contract_id: "lo2cin4bt.runtime_coverage_facts.v1".to_string(),
            request_hash: "request-hash".to_string(),
            bundle_id: "bundle".to_string(),
            bundle_content_hash: "content".to_string(),
            table_logical_hashes: BTreeMap::new(),
            execution_stream_id: "execution_1d".to_string(),
            execution_decision_grid: execution.to_vec(),
            streams,
            coverage_facts_hash: "facts".to_string(),
        };
        let roles = StrategyInputRolesV1 {
            schema_version: "strategy_input_roles.v1".to_string(),
            contract_id: "lo2cin4bt.strategy_input_roles.v1".to_string(),
            analysis_status: "supported".to_string(),
            request_hash: "request-hash".to_string(),
            bundle_id: "bundle".to_string(),
            bundle_content_hash: "content".to_string(),
            required_reference_ids: required.iter().map(|s| s.to_string()).collect(),
            comparison_only_reference_ids: comparison.iter().map(|s| s.to_string()).collect(),
            required_execution_fields: Vec::new(),
            reasons: Vec::new(),
            unresolved_paths: Vec::new(),
            diagnostics: Vec::new(),
            roles_identity_hash: "roles".to_string(),
        };
        (facts, roles)
    }

    #[test]
    fn j1_common_overlap_trims_leading_and_trailing_required_input() {
        let sessions = [
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
        ];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = sessions
            .iter()
            .enumerate()
            .map(|(i, label)| {
                fact(
                    label,
                    if (1..=3).contains(&i) {
                        "usable"
                    } else {
                        "unavailable"
                    },
                    "verified",
                )
            })
            .collect::<Vec<_>>();
        let (facts, roles) = fixture(&execution, &reference, &["required_ref"], &["benchmark"]);
        let plan = plan_projection_interval_for_labels(
            &facts,
            &roles,
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J1 plan");
        assert_eq!(
            plan.proposed_projection_start.as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-01-04"));
        assert_eq!(plan.removed_leading.len(), 1);
        assert_eq!(plan.removed_trailing.len(), 1);
    }

    #[test]
    fn j2_internal_gap_blocks_without_shortening() {
        let sessions = ["2024-01-01", "2024-01-02", "2024-01-03"];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = vec![
            fact(sessions[0], "usable", "verified"),
            fact(sessions[1], "unavailable", "verified"),
            fact(sessions[2], "usable", "verified"),
        ];
        let (facts, roles) = fixture(&execution, &reference, &["required_ref"], &[]);
        let plan = plan_projection_interval_for_labels(
            &facts,
            &roles,
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J2 plan");
        assert_eq!(
            plan.proposed_projection_start.as_deref(),
            Some("2024-01-01")
        );
        assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-01-03"));
        assert_eq!(plan.internal_projection_gaps.len(), 1);
        assert_eq!(
            plan.strict_coverage_status,
            "blocked_required_projection_gap"
        );
    }

    #[test]
    fn j3_indicator_expectation_does_not_clip_raw_coverage() {
        let sessions = ["2024-01-01", "2024-01-02", "2024-01-03"];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = sessions
            .iter()
            .map(|label| fact(label, "usable", "unknown"))
            .collect::<Vec<_>>();
        let (facts, roles) = fixture(&execution, &reference, &["required_ref"], &[]);
        let plan = plan_projection_interval_for_labels(
            &facts,
            &roles,
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J3 plan");
        assert_eq!(
            plan.proposed_projection_start.as_deref(),
            Some("2024-01-01")
        );
        assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-01-03"));
        assert_eq!(plan.strict_coverage_status, "unverified_expectations");
    }

    #[test]
    fn j4_union_is_order_invariant_and_ignores_comparison_only() {
        let sessions = ["2024-01-01", "2024-01-02", "2024-01-03"];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let (facts, roles) = fixture(&execution, &reference, &["required_ref"], &["benchmark"]);
        let mut second = roles.clone();
        second.required_reference_ids =
            vec!["required_ref".to_string(), "second_required".to_string()];
        let mut second_facts = facts.clone();
        second_facts.streams.insert(
            "second_required".to_string(),
            crate::runtime_coverage::CoverageStreamFactsV1 {
                stream_role: "reference".to_string(),
                calendar_id: "TEST".to_string(),
                timezone: "UTC".to_string(),
                records: reference.clone(),
            },
        );
        let forward = plan_projection_interval_union_for_labels(
            &second_facts,
            &[StrategyInputRolesV1 {
                required_reference_ids: vec![
                    "required_ref".to_string(),
                    "second_required".to_string(),
                ],
                ..roles.clone()
            }],
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J4 forward");
        let reverse = plan_projection_interval_union_for_labels(
            &second_facts,
            &[StrategyInputRolesV1 {
                required_reference_ids: vec![
                    "second_required".to_string(),
                    "required_ref".to_string(),
                ],
                ..roles
            }],
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J4 reverse");
        assert_eq!(
            forward.proposed_projection_start,
            reverse.proposed_projection_start
        );
        assert_eq!(
            forward.proposed_projection_end,
            reverse.proposed_projection_end
        );
        assert_eq!(
            forward.required_input_ids,
            vec!["execution_1d", "required_ref", "second_required"]
        );
        assert!(!forward
            .required_input_ids
            .contains(&"benchmark".to_string()));
    }

    #[test]
    fn b2_common_union_accepts_cross_hash_candidates_and_is_reverse_deterministic() {
        let sessions = [
            "2024-01-01",
            "2024-01-02",
            "2024-01-03",
            "2024-01-04",
            "2024-01-05",
        ];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let required_reference = sessions
            .iter()
            .enumerate()
            .map(|(index, label)| {
                fact(
                    label,
                    if (1..=3).contains(&index) {
                        "usable"
                    } else {
                        "unavailable"
                    },
                    "unknown",
                )
            })
            .collect::<Vec<_>>();
        let (facts_one, roles_one) = fixture(
            &execution,
            &required_reference,
            &["required_ref"],
            &["benchmark"],
        );
        let mut facts_two = facts_one.clone();
        facts_two.request_hash = "request-hash-two".to_string();
        facts_two.coverage_facts_hash = "facts-two".to_string();
        let mut roles_two = roles_one.clone();
        roles_two.request_hash = "request-hash-two".to_string();
        roles_two.roles_identity_hash = "roles-two".to_string();
        roles_two.required_reference_ids.clear();
        roles_two.comparison_only_reference_ids = vec!["required_ref".to_string()];
        let labels = sessions.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let forward = plan_projection_interval_batch_union_for_labels(
            &[(&facts_one, &roles_one), (&facts_two, &roles_two)],
            labels.clone(),
        )
        .expect("B2 forward common plan");
        let reverse = plan_projection_interval_batch_union_for_labels(
            &[(&facts_two, &roles_two), (&facts_one, &roles_one)],
            labels,
        )
        .expect("B2 reverse common plan");
        assert_eq!(forward.batch_plan_hash, reverse.batch_plan_hash);
        assert_eq!(
            forward.projection_interval_identity_hash,
            reverse.projection_interval_identity_hash
        );
        assert_eq!(
            forward.proposed_projection_start.as_deref(),
            Some("2024-01-02")
        );
        assert_eq!(
            forward.proposed_projection_end.as_deref(),
            Some("2024-01-04")
        );
        assert_eq!(
            forward.required_input_ids,
            vec!["execution_1d".to_string(), "required_ref".to_string()]
        );
        assert_eq!(forward.candidate_identities.len(), 2);
        assert_eq!(
            forward
                .candidate_identities
                .iter()
                .map(|candidate| candidate.request_hash.as_str())
                .collect::<Vec<_>>(),
            vec!["request-hash", "request-hash-two"]
        );
        assert_eq!(forward.strict_coverage_status, "unverified_expectations");
    }

    #[test]
    fn b2_common_union_rejects_conflicting_sealed_facts() {
        let sessions = ["2024-01-01", "2024-01-02"];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let (facts_one, roles_one) = fixture(&execution, &reference, &["required_ref"], &[]);
        let mut facts_two = facts_one.clone();
        facts_two.streams.get_mut("required_ref").unwrap().records[1].reason =
            Some("conflicting_causal_fact".to_string());
        let error = plan_projection_interval_batch_union_for_labels(
            &[(&facts_one, &roles_one), (&facts_two, &roles_one)],
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect_err("B2 must reject conflicting coverage facts");
        assert!(
            error.contains("conflicting coverage or causal facts"),
            "{error}"
        );
    }

    #[test]
    fn j5_unknown_optional_expectation_does_not_block_required_plan() {
        let sessions = ["2024-01-01", "2024-01-02"];
        let execution = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let reference = sessions
            .iter()
            .map(|label| fact(label, "usable", "verified"))
            .collect::<Vec<_>>();
        let (facts, roles) = fixture(&execution, &reference, &["required_ref"], &["optional_ref"]);
        let mut facts = facts;
        facts.streams.insert(
            "optional_ref".to_string(),
            crate::runtime_coverage::CoverageStreamFactsV1 {
                stream_role: "reference".to_string(),
                calendar_id: "TEST".to_string(),
                timezone: "UTC".to_string(),
                records: sessions
                    .iter()
                    .map(|label| fact(label, "usable", "unknown"))
                    .collect(),
            },
        );
        let plan = plan_projection_interval_for_labels(
            &facts,
            &roles,
            sessions.iter().map(|s| s.to_string()).collect(),
        )
        .expect("J5 plan");
        assert!(plan.unresolved_expectation_ids.is_empty());
        assert_eq!(plan.strict_coverage_status, "strict_coverage_pass");
    }
}
