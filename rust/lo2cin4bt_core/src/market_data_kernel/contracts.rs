use super::*;
use crate::engine_request::ExternalFeatureAlignmentPolicyV1;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataBundleV3ReplayInput {
    pub manifest: MarketDataBundleV3,
    pub bundle_root: String,
    pub batch_rows: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataBundleV3SealInput {
    pub draft_manifest: MarketDataBundleV3,
    pub ingress_root: String,
    pub output_root: String,
    pub batch_rows: usize,
}

/// Descriptor-only handoff accepted before the Rust atomic seal owns any
/// materialization.  This type intentionally carries identities and budget
/// reservations, not decoded rows or pandas/Arrow data.
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataBundleV3AtomicIngressSealRequest {
    pub schema_version: String,
    pub execution_artifact: AtomicIngressArtifactDescriptor,
    pub reference_artifacts: Vec<AtomicIngressArtifactDescriptor>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_cash_evidence_artifact"
    )]
    pub cash_evidence_artifact: Option<AtomicIngressArtifactDescriptor>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_cash_open_quote_artifact"
    )]
    pub cash_open_quote_artifact: Option<AtomicIngressArtifactDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_optional_cash_evidence_artifact")]
    pub stock_basis_action_evidence_artifact: Option<AtomicIngressArtifactDescriptor>,
    pub aggregate_metadata: AtomicIngressAggregateMetadata,
}

fn deserialize_optional_cash_open_quote_artifact<'de, D>(
    deserializer: D,
) -> Result<Option<AtomicIngressArtifactDescriptor>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "cash_open_quote_artifact must be omitted or a non-null descriptor",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataBundleV3AtomicIngressSealInput {
    pub request: MarketDataBundleV3AtomicIngressSealRequest,
    pub draft_manifest: MarketDataBundleV3,
    pub output_root: String,
    pub batch_rows: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AtomicIngressArtifactDescriptor {
    pub artifact_root: String,
    pub artifact_relative_path: String,
    pub content_hash: String,
    pub capability: Value,
    pub metadata_accounting: AtomicIngressMetadataAccounting,
    #[serde(default)]
    pub provider_id: Option<String>,
    pub connector_id: String,
    pub source_identity: Value,
    pub session_windows: Vec<Value>,
    pub calendar_rules_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub evidence_schema_version: Option<String>,
    #[serde(default)]
    pub feature_spec: Option<Value>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_stream_request_coverage"
    )]
    pub request_coverage: Option<Value>,
}

fn deserialize_optional_cash_evidence_artifact<'de, D>(
    deserializer: D,
) -> Result<Option<AtomicIngressArtifactDescriptor>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "cash_evidence_artifact must be omitted or a non-null descriptor",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn deserialize_optional_stream_request_coverage<'de, D>(
    deserializer: D,
) -> Result<Option<Value>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Option::<Value>::deserialize(deserializer)?;
    if let Some(value) = &value {
        validate_stream_request_coverage_value(value).map_err(serde::de::Error::custom)?;
    }
    Ok(value)
}

pub(crate) fn validate_stream_request_coverage_value(value: &Value) -> Result<(), String> {
    let stream: crate::engine_request::StreamRequestCoverageV1 =
        serde_json::from_value(value.clone()).map_err(|error| error.to_string())?;
    let contract = crate::engine_request::RequestCoverageContractV1 {
        contract_version: "xm2c-1".to_string(),
        execution: stream,
        references: BTreeMap::new(),
    };
    contract.validate().map_err(|error| error.to_string())
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AtomicIngressMetadataAccounting {
    pub reserved_rows: usize,
    pub reserved_encoded_bytes: usize,
    pub reservation_phase: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AtomicIngressAggregateMetadata {
    pub reserved_rows: usize,
    pub reserved_encoded_bytes: usize,
    pub max_rows: usize,
    pub max_encoded_bytes: usize,
    pub reservation_mode: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataIngressTimelineInput {
    pub schema_version: String,
    pub connector_id: String,
    pub ingress_path: String,
    pub ingress_artifact_hash: String,
    pub source_hash: String,
    pub execution_stream: Value,
    pub session_model: Value,
    pub session_window_authority: SessionWindowAuthorityInput,
    pub batch_rows: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SessionWindowAuthorityInput {
    pub calendar_id: String,
    pub rules_version: String,
    pub logical_rows_hash: String,
    pub table_path: String,
}

#[derive(Clone, Debug, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct MarketDataIngressTimelineResult {
    pub schema_version: String,
    pub row_count: usize,
    pub rows: Vec<Value>,
    pub session_window_authority: Value,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceIngressValidationInput {
    pub schema_version: String,
    pub connector_id: String,
    #[serde(default)]
    pub expected_connector_id: String,
    #[serde(default)]
    pub expected_provider_id: String,
    #[serde(default)]
    pub expected_result_schema_version: String,
    pub expected_stream_role: String,
    pub expected_feature_id: String,
    pub expected_source_path: String,
    pub expected_source_calendar_id: String,
    pub expected_timezone: String,
    pub expected_columns: Value,
    pub expected_availability_identity: Value,
    pub result: Value,
    pub batch_rows: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct ReferenceIngressValidationResult {
    pub schema_version: String,
    pub status: String,
    pub stream_role: String,
    pub row_count: usize,
    pub batch_count: usize,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct MarketDataBundleV3SealReport {
    pub status: String,
    pub bundle_id: String,
    pub content_hash: String,
    pub bundle_root: String,
    pub idempotent: bool,
    pub row_count: usize,
    pub batch_count: usize,
    pub peak_batch_rows: usize,
    pub stale_staging_recovered: usize,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarketDataBundleV3 {
    pub schema_version: String,
    pub contract_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_coverage_contract_version: Option<String>,
    pub bundle_id: String,
    pub seal: SealSpec,
    pub ingress_contract: String,
    pub aggregation_policy: AggregationPolicy,
    pub execution_stream: ExecutionStream,
    pub reference_streams: Vec<ReferenceStream>,
    pub calendars: BTreeMap<String, CalendarSpec>,
    pub tables: BundleTables,
    pub quality: QualityPolicy,
    pub lineage: BundleLineage,
    pub mapping_derivation_policy: MappingDerivationPolicy,
    pub compatibility_policy: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) expiring_futures_evidence: Option<crate::expiring_futures::FutureEvidence>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) multivenue_perpetual_evidence: Option<crate::perpetual_portfolio::Evidence>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SealSpec {
    pub state: String,
    pub descriptor_version: String,
    pub canonicalization: String,
    pub unicode_policy: String,
    pub hash_algorithm: String,
    pub content_hash: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AggregationPolicy {
    pub engine: String,
    pub direct_source: String,
    pub derived_source: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionStream {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archived_contract_spec_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_optional_account_inputs")]
    pub account_inputs: Option<crate::perpetual_account_data::AccountInputDescriptor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_type: Option<crate::binance_market_data_ingress::BinanceMarket>,
    pub stream_id: String,
    pub role: String,
    pub symbols: Vec<String>,
    pub provider_id: String,
    pub connector_id: String,
    pub calendar_id: String,
    pub timezone: String,
    pub session_scope: BarSessionScopeV1,
    pub price_basis: BarPriceBasisV1,
    pub bar_spec: BarSpec,
    pub timestamp_semantics: ExecutionTimestampSemantics,
    pub table: String,
    pub session_window_table: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_stream_request_coverage"
    )]
    pub request_coverage: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExecutionTimestampSemantics {
    pub timestamp_convention: BarTimestampConventionV1,
    pub interval_boundary: BarIntervalBoundaryV1,
    pub availability_policy: BarAvailabilityPolicyV1,
}

fn deserialize_optional_account_inputs<'de, D>(deserializer: D) -> Result<Option<crate::perpetual_account_data::AccountInputDescriptor>, D::Error>
where D: serde::Deserializer<'de> {
    crate::perpetual_account_data::AccountInputDescriptor::deserialize(deserializer).map(Some)
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ReferenceStream {
    pub feature_id: String,
    pub feature_identity: ExternalFeatureIdentity,
    pub source: ReferenceSource,
    pub connector_id: String,
    pub availability_identity: AvailabilityIdentity,
    pub calendar_id: String,
    pub timezone: String,
    pub bar_spec: BarSpec,
    pub event_time_field: String,
    pub available_time_field: String,
    pub source_row_id_field: String,
    pub table: String,
    pub session_window_table: String,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_stream_request_coverage"
    )]
    pub request_coverage: Option<Value>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BarSpec {
    pub aggregation: String,
    pub step: usize,
    pub unit: String,
    pub price_type: String,
    pub partial_final_bar_policy: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ReferenceSource {
    ProviderBars {
        provider_id: String,
        symbol: String,
    },
    LocalFile {
        path: String,
        event_time_column: String,
        available_time_column: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "model", deny_unknown_fields)]
pub enum AvailabilityIdentity {
    #[serde(rename = "provider_session_close_plus_assumed_lag")]
    ProviderSessionClosePlusAssumedLag {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
    #[serde(rename = "provider_bar_close_plus_assumed_lag")]
    ProviderBarClosePlusAssumedLag {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
    #[serde(rename = "explicit_column")]
    ExplicitColumn {
        lag: String,
        lag_semantics: String,
        identity_component: String,
        event_time_field: String,
        available_time_field: String,
        max_age: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureIdentity {
    pub schema_version: String,
    pub contract_id: String,
    pub feature_id: String,
    pub source: ExternalFeatureSourceIdentity,
    pub field: String,
    pub bar_spec: BarSpec,
    pub calendar_id: String,
    pub timezone: String,
    pub availability: AvailabilityIdentity,
    pub alignment: ExternalFeatureAlignmentIdentity,
    pub validator_replay: ExternalFeatureValidatorReplayIdentity,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExternalFeatureSourceIdentity {
    ProviderBars {
        provider_id: String,
        symbol: String,
        window: ExternalFeatureProviderWindow,
    },
    LocalFile {
        path: String,
        event_time_column: String,
        available_time_column: String,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureProviderWindow {
    pub start: String,
    pub end_exclusive: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureAlignmentIdentity {
    pub destination_execution_stream_id: String,
    pub destination_calendar_id: String,
    pub destination_timezone: String,
    #[serde(
        default,
        deserialize_with = "deserialize_external_feature_alignment_identity_policy_version",
        skip_serializing_if = "crate::engine_request::is_legacy_alignment_policy"
    )]
    pub policy_version: ExternalFeatureAlignmentPolicyV1,
    pub session_relation: String,
    pub carry_policy: String,
    pub order_cutoff: ExternalFeatureOrderCutoffIdentity,
    pub close_action: String,
    pub missing_destination_close: String,
}

impl ExternalFeatureAlignmentIdentity {
    pub(crate) fn uses_previous_source_session(&self) -> bool {
        crate::engine_request::uses_previous_source_session(&self.session_relation, &self.carry_policy)
    }

    pub(super) fn valid_asof_selection(&self) -> bool {
        crate::engine_request::valid_asof_selection(&self.session_relation, &self.carry_policy)
    }
}

fn deserialize_external_feature_alignment_identity_policy_version<'de, D>(
    deserializer: D,
) -> Result<ExternalFeatureAlignmentPolicyV1, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = String::deserialize(deserializer)?;
    match value.as_str() {
        "asof_available.v1" => Ok(ExternalFeatureAlignmentPolicyV1::AsofAvailableV1),
        _ => Err(serde::de::Error::custom(format!(
            "unsupported explicit external feature alignment identity policy_version: {value}"
        ))),
    }
}

#[cfg(test)]
mod xm1b_tests {
    use super::*;

    fn alignment_value() -> Value {
        serde_json::json!({
            "destination_execution_stream_id": "execution_daily",
            "destination_calendar_id": "XNYS",
            "destination_timezone": "America/New_York",
            "session_relation": "same_official_session_label",
            "carry_policy": "forbidden",
            "order_cutoff": {
                "model": "explicit_utc_timestamp_evidence",
                "timestamp_field": "order_cutoff_timestamp",
                "destination_open_field": "destination_open_timestamp",
                "comparison": "available_time <= order_cutoff < destination_session_open"
            },
            "close_action": "pre_scheduled_destination_session_close",
            "missing_destination_close": "fail_run"
        })
    }

    #[test]
    fn xm1b_identity_round_trips_asof_and_omits_legacy_default() {
        let legacy: ExternalFeatureAlignmentIdentity =
            serde_json::from_value(alignment_value()).unwrap();
        assert!(!serde_json::to_value(&legacy)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("policy_version"));

        let mut asof = alignment_value();
        asof["policy_version"] = serde_json::json!("asof_available.v1");
        asof["session_relation"] = serde_json::json!("latest_available_at_destination_cutoff");
        asof["carry_policy"] = serde_json::json!("bounded_by_max_age");
        let parsed: ExternalFeatureAlignmentIdentity = serde_json::from_value(asof).unwrap();
        assert_eq!(
            serde_json::to_value(parsed).unwrap()["policy_version"],
            "asof_available.v1"
        );
    }

    #[test]
    fn xm1b_identity_rejects_noncanonical_or_invalid_explicit_policy_values() {
        for value in [
            serde_json::json!(null),
            serde_json::json!("future.v9"),
            serde_json::json!("legacy_strict"),
            serde_json::json!("asof_available_v1"),
            serde_json::json!(7),
        ] {
            let displayed_value = value.to_string();
            let mut alignment = alignment_value();
            alignment["policy_version"] = value;
            assert!(
                serde_json::from_value::<ExternalFeatureAlignmentIdentity>(alignment).is_err(),
                "unexpectedly accepted explicit policy_version {displayed_value}"
            );
        }
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureOrderCutoffIdentity {
    pub model: String,
    pub timestamp_field: String,
    pub destination_open_field: String,
    pub comparison: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalFeatureValidatorReplayIdentity {
    pub source: String,
    pub policy: String,
    pub evidence_fields: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct CalendarSpec {
    pub calendar_id: String,
    pub timezone: String,
    pub rules_version: String,
    pub logical_rows_hash: String,
    pub session_window_table: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BundleTables {
    pub execution_rows: TableSpec,
    pub reference_rows: BTreeMap<String, TableSpec>,
    pub session_windows: BTreeMap<String, TableSpec>,
    pub eligibility_mapping: Option<TableSpec>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_cash_execution_evidence"
    )]
    pub cash_execution_evidence: Option<TableSpec>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "deserialize_optional_cash_open_quote_evidence"
    )]
    pub cash_open_quote_evidence: Option<TableSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "deserialize_optional_cash_execution_evidence")]
    pub stock_basis_action_evidence: Option<TableSpec>,
}

fn deserialize_optional_cash_open_quote_evidence<'de, D>(
    deserializer: D,
) -> Result<Option<TableSpec>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "cash_open_quote_evidence must be omitted or a non-null table",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

fn deserialize_optional_cash_execution_evidence<'de, D>(
    deserializer: D,
) -> Result<Option<TableSpec>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = Value::deserialize(deserializer)?;
    if value.is_null() {
        return Err(serde::de::Error::custom(
            "cash_execution_evidence must be omitted or a non-null table",
        ));
    }
    serde_json::from_value(value)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceDerivationInput { pub path: String, pub sha256: String }

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct TableSpec {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_derivation_input: Option<SourceDerivationInput>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stock_price_basis_policy: Option<Value>,
    pub table_id: String,
    pub role: String,
    pub transport: String,
    pub path: String,
    pub row_count: usize,
    pub ordered_fields: Vec<LogicalField>,
    pub logical_rows_hash_algorithm: String,
    pub logical_rows_hash: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LogicalField {
    pub name: String,
    pub arrow_type: String,
    pub nullable: bool,
    pub semantic_role: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct QualityPolicy {
    pub missing: String,
    pub duplicate: String,
    pub out_of_order: String,
    pub non_finite: String,
    pub ohlcv: String,
    pub carry: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct BundleLineage {
    pub finalized: bool,
    pub execution: LineageItem,
    pub references: BTreeMap<String, LineageItem>,
    pub source_units: BTreeMap<String, Vec<SourceUnit>>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LineageItem {
    pub source_hash: String,
    pub connector_id: String,
    pub availability_model: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct SourceUnit {
    pub kind: String,
    pub unit_id: String,
    pub ordinal: usize,
    pub logical_rows_hash: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MappingDerivationPolicy {
    pub policy_id: String,
    pub source_calendar_field: String,
    pub destination_calendar_id: String,
    pub session_relation: String,
    pub order_cutoff: OrderCutoffPolicy,
    pub missing_destination_session: String,
    pub selection_tie_break: Vec<String>,
    pub reference_fields: BTreeMap<String, String>,
    pub session_fields: BTreeMap<String, String>,
    pub freshness: FreshnessPolicy,
    pub reason_enum: Vec<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct OrderCutoffPolicy {
    pub basis: String,
    pub offset: String,
    pub available_time_comparison: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FreshnessPolicy {
    pub basis: String,
    pub max_age_field: String,
    pub comparison: String,
    pub applies_after: String,
    pub stale_reason: String,
    pub stale_value_policy: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct MarketDataTableReplayReport {
    pub table_id: String,
    pub role: String,
    pub row_count: usize,
    pub row_group_count: usize,
    pub batch_count: usize,
    pub logical_rows_hash: String,
}

#[derive(Clone, Debug, Serialize, PartialEq, Eq)]
pub struct MarketDataBundleV3ReplayReport {
    pub status: String,
    pub policy: String,
    pub schema_version: String,
    pub bundle_id: String,
    pub content_hash: String,
    pub seal_state: String,
    pub sealed_identity: String,
    pub aggregation_route: String,
    pub table_count: usize,
    pub row_count: usize,
    pub batch_count: usize,
    pub row_group_count: usize,
    pub peak_batch_rows: usize,
    pub scratch_peak_bytes: u64,
    pub stale_scratch_recovered: usize,
    pub tables: Vec<MarketDataTableReplayReport>,
}

impl AvailabilityIdentity {
    pub(super) fn model(&self) -> &'static str {
        match self {
            Self::ProviderSessionClosePlusAssumedLag { .. } => {
                "provider_session_close_plus_assumed_lag"
            }
            Self::ProviderBarClosePlusAssumedLag { .. } => "provider_bar_close_plus_assumed_lag",
            Self::ExplicitColumn { .. } => "explicit_column",
        }
    }
    pub(crate) fn lag(&self) -> &str {
        match self {
            Self::ProviderSessionClosePlusAssumedLag { lag, .. }
            | Self::ProviderBarClosePlusAssumedLag { lag, .. }
            | Self::ExplicitColumn { lag, .. } => lag,
        }
    }
    pub(super) fn identity_component(&self) -> &str {
        match self {
            Self::ProviderSessionClosePlusAssumedLag {
                identity_component, ..
            }
            | Self::ProviderBarClosePlusAssumedLag {
                identity_component, ..
            }
            | Self::ExplicitColumn {
                identity_component, ..
            } => identity_component,
        }
    }

    pub(crate) fn max_age(&self) -> &str {
        match self {
            Self::ProviderSessionClosePlusAssumedLag { max_age, .. }
            | Self::ProviderBarClosePlusAssumedLag { max_age, .. }
            | Self::ExplicitColumn { max_age, .. } => max_age,
        }
    }
}
