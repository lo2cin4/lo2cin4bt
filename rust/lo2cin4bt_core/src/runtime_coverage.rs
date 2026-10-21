//! Pure, sealed per-stream coverage facts for the V3 runtime bundle.
//!
//! This module deliberately reports facts only. It does not classify strategy
//! roots, resolve an evaluation interval, or infer source cadence/deadlines.

use crate::engine_request::EngineRequestV2;
use crate::market_data_kernel::MarketDataBundleV3;
use crate::runtime_input_roles::analyze_strategy_input_roles;
use crate::runtime_market_data_view::RuntimeMarketDataBundle;
use crate::runtime_projection_interval::plan_projection_interval;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

pub(crate) const RUNTIME_COVERAGE_FACTS_SCHEMA_VERSION: &str = "runtime_coverage_facts.v1";
pub(crate) const RUNTIME_COVERAGE_FACTS_CONTRACT_ID: &str = "lo2cin4bt.runtime_coverage_facts.v1";

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MarketDataBundleV3CoverageProbeInput {
    pub engine_request: EngineRequestV2,
    pub market_data_bundle: MarketDataBundleV3,
    pub market_data_bundle_root: String,
}
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CoverageDecisionFactV1 {
    pub session_label: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decision_cutoff_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub destination_open_timestamp: Option<String>,
    pub projection_status: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_source_row_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_event_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub selected_available_timestamp: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub declared_max_age: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observed_age_seconds: Option<i64>,
    pub expectation_status: String,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct CoverageStreamFactsV1 {
    pub stream_role: String,
    pub calendar_id: String,
    pub timezone: String,
    pub records: Vec<CoverageDecisionFactV1>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct RuntimeCoverageFactsV1 {
    pub schema_version: String,
    pub contract_id: String,
    pub request_hash: String,
    pub bundle_id: String,
    pub bundle_content_hash: String,
    pub table_logical_hashes: BTreeMap<String, String>,
    pub execution_stream_id: String,
    pub execution_decision_grid: Vec<CoverageDecisionFactV1>,
    pub streams: BTreeMap<String, CoverageStreamFactsV1>,
    pub coverage_facts_hash: String,
}

impl RuntimeCoverageFactsV1 {
    pub(crate) fn finalize(mut self) -> Result<Self, String> {
        self.coverage_facts_hash.clear();
        let mut canonical = serde_json::to_value(&self)
            .map_err(|error| format!("runtime coverage facts serialization failed: {error}"))?;
        canonical
            .as_object_mut()
            .ok_or_else(|| "runtime coverage facts did not serialize as an object".to_string())?
            .remove("coverage_facts_hash");
        let bytes = serde_jcs::to_vec(&canonical)
            .map_err(|error| format!("runtime coverage facts canonicalization failed: {error}"))?;
        self.coverage_facts_hash = format!("{:x}", Sha256::digest(bytes));
        Ok(self)
    }
}

pub(crate) fn run_market_data_bundle_v3_coverage_probe(
    input: MarketDataBundleV3CoverageProbeInput,
) -> Result<Value, String> {
    input
        .engine_request
        .validate()
        .map_err(|error| format!("coverage probe engine request validation failed: {error}"))?;
    let mut counts = crate::runtime_market_data_view::RuntimeMarketDataOperationCounts::default();
    let bundle = RuntimeMarketDataBundle::from_v3_base_with_counts(
        &input.engine_request,
        &input.market_data_bundle,
        &input.market_data_bundle_root,
        &mut counts,
    )?;
    let facts = bundle.build_coverage_facts(
        &input.engine_request.request_hash,
        &input.market_data_bundle,
    )?;
    let reference_ids = input
        .market_data_bundle
        .reference_streams
        .iter()
        .map(|stream| stream.feature_id.clone())
        .collect();
    let roles = analyze_strategy_input_roles(
        &input.engine_request,
        &reference_ids,
        &input.market_data_bundle.bundle_id,
        &input.market_data_bundle.seal.content_hash,
    )?;
    let projection_interval_plan = plan_projection_interval(&input.engine_request, &facts, &roles)?;
    let mut response = serde_json::to_value(facts).map_err(|error| {
        format!("runtime coverage facts transport serialization failed: {error}")
    })?;
    response
        .as_object_mut()
        .ok_or_else(|| {
            "runtime coverage facts response did not serialize as an object".to_string()
        })?
        .insert(
            "strategy_input_roles".to_string(),
            serde_json::to_value(roles).map_err(|error| {
                format!("strategy input roles transport serialization failed: {error}")
            })?,
        );
    response
        .as_object_mut()
        .ok_or_else(|| {
            "runtime coverage facts response did not serialize as an object".to_string()
        })?
        .insert(
            "projection_interval_plan".to_string(),
            serde_json::to_value(projection_interval_plan).map_err(|error| {
                format!("projection interval plan transport serialization failed: {error}")
            })?,
        );
    Ok(response)
}
