//! Rust-owned runtime view for the sealed market-data v3 contract.
//!
//! This is an in-memory consumer view only. It never writes a v2 manifest or
//! artifact, and it is constructed after the v3 bundle has been validated. It
//! exists so the established accounting kernels can consume the canonical
//! long-form rows without moving validation, sorting, deduplication, or
//! fallback behaviour back into Python.

use crate::bar_aggregation::parse_utc_nanos;
use crate::computed_fields::{
    materialize_computed_field_specs, prepare_computed_fields_backed_with_calendars, ComputedFieldSpec, DateView,
    NumericHistory, RowHistory, StoredField,
};
use crate::engine_request::EvaluationStartModeV1;
#[cfg(test)]
use crate::engine_request::MarketDataBundleV2;
use crate::engine_request::{
    parse_external_feature_max_age_ns, BarPriceBasisV1, BarTimestampConventionV1,
    ContractBarSpecV1, ContractBarUnitV1, EngineRequestV2, MarketDataExecutionRoleV2,
    MarketDataExecutionStreamV2, MarketDataExternalSourceKindV2, MarketDataExternalSourceV2,
    MarketDataIndexKind, MarketDataLineageV2, MarketDataOhlcvBindingsV2, MarketDataSessionWindowV2,
    MarketDataTimestampSemanticsV2,
};
use crate::engine_runtime::{
    EffectiveScoringContextV1, EvaluationSeedContext,
};
use crate::market_data_kernel::{
    reference_is_fresh, replay_market_data_bundle_v3_with_consumer, MarketDataBundleV3,
    MarketDataBundleV3ReplayBatchConsumer, MarketDataBundleV3ReplayInput, ReferenceStream, TableSpec,
};
use crate::runtime_coverage::{
    CoverageDecisionFactV1, CoverageStreamFactsV1, RuntimeCoverageFactsV1,
    RUNTIME_COVERAGE_FACTS_CONTRACT_ID, RUNTIME_COVERAGE_FACTS_SCHEMA_VERSION,
};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow_schema::DataType as ArrowDataType;
use polars::prelude::*;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;
mod execution_index;
use execution_index::*;
mod execution_columns;
use execution_columns::*;
mod replay_storage;
use replay_storage::*;
mod asof_index;
use asof_index::*;
mod position_index;
use position_index::*;

type RuntimeWideTables = BTreeMap<&'static str, DataFrame>;
type RuntimeExecutionFrames = (usize, DataFrame, RuntimeWideTables);

#[derive(Clone, Copy)]
pub(crate) struct RuntimeReplayControl<'a> {
    pub canceled: &'a dyn Fn() -> bool,
    pub progress: &'a dyn Fn(&str, usize),
    pub phase_progress: &'a dyn Fn(&str, &str),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum RuntimeMarketDataTableKind {
    Ordinary,
    ReferenceBase,
    ReferenceDerived,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct RuntimeMarketDataOperationCounts {
    pub bundle_replay_count: usize,
    pub execution_table_read_count: usize,
    pub session_table_read_count: usize,
    pub eligibility_table_read_count: usize,
    pub reference_table_read_count: usize,
    pub post_replay_file_open_count: usize,
    pub source_domain_materialization_count: usize,
    pub source_domain_feature_compute_count: usize,
}

#[derive(Clone)]
struct RuntimeReferenceSource {
    reference: crate::market_data_kernel::ReferenceStream,
    frame: DataFrame,
}

#[derive(Clone)]
struct RuntimeReferenceMaterializationState {
    projection_context: Arc<ReferenceProjectionContext>,
    sources: Vec<RuntimeReferenceSource>,
}

#[derive(Clone)]
pub(crate) struct RuntimeMarketDataTable {
    #[cfg(test)]
    pub path: Option<String>,
    pub row_count: usize,
    pub frame: Option<DataFrame>,
    pub kind: RuntimeMarketDataTableKind,
}

#[derive(Clone)]
pub(crate) struct RuntimeMarketDataBundle {
    pub content_hash: String,
    pub symbols: Vec<String>,
    pub calendar: String,
    pub timezone: String,
    pub row_count: usize,
    pub time_column: String,
    pub execution_stream: MarketDataExecutionStreamV2,
    pub session_windows: Vec<MarketDataSessionWindowV2>,
    pub tables: BTreeMap<String, RuntimeMarketDataTable>,
    pub lineage: MarketDataLineageV2,
    // Sealed facts are immutable across candidate views. Cloning a bundle
    // shares this history; request-specific coverage outputs remain owned.
    execution_coverage_facts: Arc<ExecutionCoverageFacts>,
    reference_materialization: Option<Arc<RuntimeReferenceMaterializationState>>,
    sealed_pre_session_proofs: BTreeMap<String, SealedPreSessionProofToken>,
    pub(crate) effective_scoring_context: Option<EffectiveScoringContextV1>,
    // Declared last so mapped table/reference buffers drop before their files.
    _source_spill_lease: Option<Arc<ReplaySpillStorage>>,
    _execution_spill_lease: Option<Arc<ReplaySpillStorage>>,
    _reference_spill_lease: Option<Arc<ReplaySpillStorage>>,
}

fn condition_unknown_at_warmup(condition: &serde_json::Value, values: &BTreeMap<String, Option<f64>>) -> bool {
    for key in ["all", "any"] {
        if let Some(children) = condition.get(key).and_then(serde_json::Value::as_array) {
            return !children.is_empty() && children.iter().all(|child| condition_unknown_at_warmup(child, values));
        }
    }
    if let Some(child) = condition.get("not") { return condition_unknown_at_warmup(child, values); }
    let Some(field) = condition.get("field").and_then(serde_json::Value::as_str) else { return false; };
    let Some(left) = values.get(field) else { return false; };
    let left_missing = left.is_none_or(|value| !value.is_finite());
    if let Some(right) = condition.get("right_field").and_then(serde_json::Value::as_str) {
        let Some(right) = values.get(right) else { return false; };
        return left_missing || right.is_none_or(|value| !value.is_finite());
    }
    left_missing
}

fn verify_previous_session_labels(sessions: &[String], destination: &str, source: &str) -> Result<(), String> {
    let index = match sessions.binary_search_by(|label| label.as_str().cmp(destination)) {
        Ok(index) => index,
        Err(index) if index < sessions.len() => index,
        Err(_) => return Err(format!("previous source session proof: destination outside source coverage: {destination}")),
    };
    let previous = index.checked_sub(1).and_then(|i| sessions.get(i))
        .ok_or_else(|| format!("previous source session proof: no prior sealed session for {destination}"))?;
    if previous != source {
        return Err(format!("previous source session proof: expected {previous}, selected {source} for {destination}"));
    }
    Ok(())
}

/// Opaque proof capability issued only after the sealed v3 reference-derived
/// fields have been materialized and their mapping evidence has been checked.
/// Runtime execution accepts this capability instead of re-running the
/// ordinary EngineRequestV2 validator, so a pending preparation state cannot
/// be mistaken for a validated request.
#[derive(Clone, Debug)]
pub(crate) struct SealedPreSessionProofToken {
    request_hash: String,
    content_hash: String,
    dependency_fields: BTreeSet<String>,
}

impl SealedPreSessionProofToken {
    pub(crate) fn verify_binding(
        &self,
        request: &EngineRequestV2,
        bundle: &RuntimeMarketDataBundle,
    ) -> Result<(), String> {
        if self.request_hash != request.request_hash {
            return Err("sealed pre-session proof request identity mismatch".to_string());
        }
        if self.content_hash != bundle.content_hash {
            return Err("sealed pre-session proof content identity mismatch".to_string());
        }
        if self.dependency_fields.is_empty() {
            return Err("sealed pre-session proof dependency set is empty".to_string());
        }
        Ok(())
    }
}

fn decode_runtime_stream_coverage(
    value: &Option<serde_json::Value>,
    label: &str,
) -> Result<Option<crate::engine_request::StreamRequestCoverageV1>, String> {
    value
        .as_ref()
        .map(|value| {
            serde_json::from_value(value.clone()).map_err(|error| {
                format!("xm2c-1 runtime {label} request_coverage is invalid: {error}")
            })
        })
        .transpose()
}

fn validate_runtime_stream_coverage(
    manifest: &MarketDataBundleV3,
    coverage: &crate::engine_request::StreamRequestCoverageV1,
    label: &str,
    stream_calendar_id: &str,
    stream_timezone: &str,
    stream_session_window_table: &str,
) -> Result<(), String> {
    let contract = crate::engine_request::RequestCoverageContractV1 {
        contract_version: "xm2c-1".to_string(),
        execution: coverage.clone(),
        references: BTreeMap::new(),
    };
    contract
        .validate()
        .map_err(|error| format!("xm2c-1 runtime {label} coverage validation failed: {error}"))?;
    let window = &coverage.declared_request_window;
    if window.calendar_id != stream_calendar_id || window.timezone != stream_timezone {
        return Err(format!(
            "xm2c-1 runtime {label} declared window calendar/timezone does not match sealed stream"
        ));
    }
    let calendar = manifest.calendars.get(stream_calendar_id).ok_or_else(|| {
        format!("xm2c-1 runtime {label} sealed calendar is missing: {stream_calendar_id}")
    })?;
    if calendar.calendar_id != window.calendar_id
        || calendar.timezone != window.timezone
        || calendar.rules_version != window.calendar_rules_version
        || calendar.logical_rows_hash != window.calendar_logical_rows_hash
        || calendar.session_window_table != stream_session_window_table
    {
        return Err(format!(
            "xm2c-1 runtime {label} calendar identity does not match sealed calendar"
        ));
    }
    let materialized = coverage
        .materialized_coverage
        .as_ref()
        .ok_or_else(|| format!("xm2c-1 runtime {label} materialized coverage is missing"))?;
    let session_table = manifest
        .tables
        .session_windows
        .get(&calendar.session_window_table)
        .ok_or_else(|| {
            format!(
                "xm2c-1 runtime {label} session window table is missing: {}",
                calendar.session_window_table
            )
        })?;
    if materialized.session_window_table != calendar.session_window_table
        || materialized.session_window_table_logical_hash != session_table.logical_rows_hash
        || materialized.session_count != session_table.row_count as u64
        || materialized.row_count != session_table.row_count as u64
    {
        return Err(format!(
            "xm2c-1 runtime {label} materialized session coverage does not match sealed table"
        ));
    }
    if materialized.session_count == 0
        && (materialized.row_count != 0
            || materialized.first_session_label.is_some()
            || materialized.last_session_label.is_some())
    {
        return Err(format!(
            "xm2c-1 runtime {label} all-closed coverage must be explicit zero with null labels"
        ));
    }
    Ok(())
}

fn validate_runtime_request_coverage(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
) -> Result<(), String> {
    let manifest_opt_in = manifest.request_coverage_contract_version.is_some()
        || manifest.execution_stream.request_coverage.is_some()
        || manifest
            .reference_streams
            .iter()
            .any(|stream| stream.request_coverage.is_some());
    let Some(request_coverage) = request.data_requirements.request_coverage.as_ref() else {
        if manifest_opt_in {
            return Err(
                "xm2c-1 runtime request_coverage is missing from EngineRequest".to_string(),
            );
        }
        if manifest.request_coverage_contract_version.is_some() {
            return Err("xm2c-1 runtime manifest coverage version is orphaned".to_string());
        }
        return Ok(());
    };
    request_coverage
        .validate()
        .map_err(|error| format!("xm2c-1 runtime EngineRequest coverage is invalid: {error}"))?;
    if manifest.request_coverage_contract_version.as_deref() != Some("xm2c-1") {
        return Err("xm2c-1 runtime manifest coverage version is missing".to_string());
    }
    let execution =
        decode_runtime_stream_coverage(&manifest.execution_stream.request_coverage, "execution")?
            .ok_or_else(|| "xm2c-1 runtime execution coverage is missing".to_string())?;
    if execution != request_coverage.execution {
        return Err("xm2c-1 runtime execution coverage differs from request".to_string());
    }
    validate_runtime_stream_coverage(
        manifest,
        &execution,
        "execution",
        &manifest.execution_stream.calendar_id,
        &manifest.execution_stream.timezone,
        &manifest.execution_stream.session_window_table,
    )?;
    if request_coverage.references.len() != manifest.reference_streams.len() {
        return Err("xm2c-1 runtime reference coverage cardinality mismatch".to_string());
    }
    for reference in &manifest.reference_streams {
        let expected = request_coverage
            .references
            .get(&reference.feature_id)
            .ok_or_else(|| {
                format!(
                    "xm2c-1 runtime request coverage is missing reference {}",
                    reference.feature_id
                )
            })?;
        let actual = decode_runtime_stream_coverage(&reference.request_coverage, "reference")?
            .ok_or_else(|| {
                format!(
                    "xm2c-1 runtime reference coverage is missing: {}",
                    reference.feature_id
                )
            })?;
        if &actual != expected {
            return Err(format!(
                "xm2c-1 runtime reference coverage differs from request: {}",
                reference.feature_id
            ));
        }
        validate_runtime_stream_coverage(
            manifest,
            &actual,
            &format!("reference {}", reference.feature_id),
            &reference.calendar_id,
            &reference.timezone,
            &reference.session_window_table,
        )?;
    }
    Ok(())
}
pub(crate) struct WindowReferenceHistory {
    pub(crate) clocks: BTreeMap<String, Vec<Option<i64>>>,
    pub(crate) fields: BTreeMap<String, StoredField>,
    pub(crate) rows: BTreeMap<String, (usize, String, i64, i64)>,
}

impl RuntimeMarketDataBundle {
    #[cfg(test)]
    pub(crate) fn from_v2(bundle: &MarketDataBundleV2) -> Self {
        let tables = bundle
            .tables
            .iter()
            .map(|(name, table)| {
                (
                    name.clone(),
                    RuntimeMarketDataTable {
                        #[cfg(test)]
                        path: table.path.clone(),
                        row_count: table.row_count,
                        frame: None,
                        kind: RuntimeMarketDataTableKind::Ordinary,
                    },
                )
            })
            .collect();
        Self {
            content_hash: bundle.content_hash.clone(),
            symbols: bundle.symbols.clone(),
            calendar: bundle.calendar.clone(),
            timezone: bundle.timezone.clone(),
            row_count: bundle.row_count,
            time_column: bundle.time_column.clone(),
            execution_stream: bundle.execution_stream.clone(),
            session_windows: bundle.session_windows.clone(),
            tables,
            lineage: bundle.lineage.clone(),
            execution_coverage_facts: Arc::new(ExecutionCoverageFacts::default()),
            reference_materialization: None,
            sealed_pre_session_proofs: BTreeMap::new(),
            effective_scoring_context: None,
            _source_spill_lease: None,
            _execution_spill_lease: None,
            _reference_spill_lease: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn from_v3(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
    ) -> Result<Self, String> {
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let base = Self::from_v3_base_with_counts(request, manifest, bundle_root, &mut counts)?;
        let seed_context = crate::engine_runtime::evaluation_seed_context(request).map_err(|error| error.to_string())?;
        base.materialize_source_domain_fields_with_counts(
            request,
            seed_context.as_ref(),
            &mut counts,
        )
    }

    pub(crate) fn from_v3_base_with_counts(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
        counts: &mut RuntimeMarketDataOperationCounts,
    ) -> Result<Self, String> {
        Self::from_v3_base_for_account(request, manifest, bundle_root, counts, false, None, None)
    }

    pub(crate) fn from_v3_base_with_control(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
        counts: &mut RuntimeMarketDataOperationCounts,
        control: RuntimeReplayControl<'_>,
    ) -> Result<Self, String> {
        Self::from_v3_base_for_account(request, manifest, bundle_root, counts, false, Some(control), None)
    }

    pub(crate) fn validate_cash_batch_source_request(
        request: &EngineRequestV2, manifest: &MarketDataBundleV3,
    ) -> Result<(), String> {
        validate_runtime_request_coverage(request, manifest)?;
        validate_v3_reference_identity_binding(request, manifest)?;
        let stream = request.data_requirements.bar_time.streams.iter()
            .find(|stream| stream.stream_id == request.strategy.stream_binding.execution_stream_id)
            .ok_or_else(|| "v3 runtime execution stream is missing from EngineRequest".to_string())?;
        let session = &request.data_requirements.bar_time.session_model;
        runtime_execution_stream_from_v3(ExecutionRequestIdentity {
            stream, provider: &request.data_requirements.provider,
            symbols: &request.data_requirements.symbols, calendar: &session.calendar_id,
            timezone: &session.timezone, session_scope: session.session_scope,
            price_basis: request.data_requirements.bar_time.price_model.price_basis,
        }, &manifest.execution_stream)?;
        Ok(())
    }

    pub(crate) fn from_v3_base_with_fanout<'a>(
        request: &EngineRequestV2, manifest: &MarketDataBundleV3, bundle_root: &str,
        counts: &mut RuntimeMarketDataOperationCounts, control: RuntimeReplayControl<'a>,
        consumer: &'a mut dyn MarketDataBundleV3ReplayBatchConsumer,
    ) -> Result<Self, String> {
        Self::from_v3_base_for_account(request, manifest, bundle_root, counts, false, Some(control), Some(consumer))
    }

    pub(crate) fn verify_perpetual_account_inputs(manifest:&MarketDataBundleV3, bundle_root:&str,config:crate::perpetual_account::Config)->Result<crate::cash_execution_matcher::AccountInputTimeline,String>{
        if manifest.execution_stream.market_type
            != Some(crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual)
            || manifest.execution_stream.symbols != vec![config.identity.instrument.clone()]
        {
            return Err("perpetual preparation requires one matching perpetual instrument".into());
        }
        let descriptor = manifest
            .execution_stream
            .account_inputs
            .as_ref()
            .ok_or("perpetual preparation requires sealed account inputs")?;
        crate::cash_execution_matcher::AccountInputTimeline::load(
            std::path::Path::new(bundle_root),
            descriptor,
            &manifest.execution_stream.symbols,
            config,
            &manifest.seal.content_hash,
        )
    }

    /// Account-typed preparation for the same sealed decoder. This is not an
    /// ordinary margin/cash execution admission: those paths retain the guard.
    /// The account attachment is verified before any strategy-readable view.
    pub(crate) fn from_v3_perpetual_preparation(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
        config: crate::perpetual_account::Config,
        control: Option<RuntimeReplayControl<'_>>,
    ) -> Result<(Self, crate::cash_execution_matcher::AccountInputTimeline), String> {
        let inputs=Self::verify_perpetual_account_inputs(manifest,bundle_root,config)?;
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let bundle = Self::from_v3_base_for_account(
            request,
            manifest,
            bundle_root,
            &mut counts,
            true,
            control,
            None,
        )?;
        Ok((bundle, inputs))
    }

    fn from_v3_base_for_account<'a>(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
        counts: &mut RuntimeMarketDataOperationCounts,
        perpetual_preparation: bool,
        control: Option<RuntimeReplayControl<'a>>,
        fanout: Option<&'a mut dyn MarketDataBundleV3ReplayBatchConsumer>,
    ) -> Result<Self, String> {
        validate_runtime_request_coverage(request, manifest)?;
        if !perpetual_preparation
            && manifest.execution_stream.market_type
                == Some(crate::binance_market_data_ingress::BinanceMarket::UsdtPerpetual)
        {
            return Err("perpetual_account_not_supported: perpetual bundle cannot execute through cash or normalized margin".to_string());
        }
        validate_v3_reference_identity_binding(request, manifest)?;
        let requires_previous_source_session_proof = request
            .simulation
            .risk
            .get("requires_previous_source_session_proof")
            .is_some();
        let replay_tables =
            RuntimeReplayTables::from_manifest(manifest, requires_previous_source_session_proof)?;
        let mut replay_frames = RuntimeReplayFrameCollector::new(replay_tables.table_ids());
        replay_frames.control = control;
        replay_frames.fanout = fanout;
        replay_market_data_bundle_v3_with_consumer(
            MarketDataBundleV3ReplayInput {
                manifest: manifest.clone(),
                bundle_root: bundle_root.to_string(),
                batch_rows: 8_192,
            },
            &mut replay_frames,
        )
        .map_err(|error| format!("market_data_bundle_v3_replay_failed: {error}"))?;
        counts.bundle_replay_count += 1;
        if manifest.execution_stream.provider_id == "binance" {
            runtime_source_phase(control, "provider_artifact_validation", || {
                crate::binance_market_data_ingress::validate_market_artifact(
                    &std::path::Path::new(bundle_root).join(&manifest.tables.execution_rows.path),
                    manifest.execution_stream.market_type.unwrap_or_default(),
                )
            })?;
        }

        let execution_request = request
            .data_requirements
            .bar_time
            .streams
            .iter()
            .find(|stream| stream.stream_id == request.strategy.stream_binding.execution_stream_id)
            .ok_or_else(|| {
                "v3 runtime execution stream is missing from EngineRequest".to_string()
            })?;
        let session_model = &request.data_requirements.bar_time.session_model;
        let execution_stream = runtime_execution_stream_from_v3(
            ExecutionRequestIdentity {
                stream: execution_request,
                provider: &request.data_requirements.provider,
                symbols: &request.data_requirements.symbols,
                calendar: &session_model.calendar_id,
                timezone: &session_model.timezone,
                session_scope: session_model.session_scope,
                price_basis: request.data_requirements.bar_time.price_model.price_basis,
            },
            &manifest.execution_stream,
        )?;

        let sparse_prehistory_before = if request.simulation.cash_quantity_capability.as_ref().is_some_and(|capability| capability["schema_version"] == "cash_quantity_execution.v5")
            && execution_stream.bar_spec.unit == ContractBarUnitV1::Day
            && execution_stream.row_key_kind == MarketDataIndexKind::SessionLabel {
            Some(request.workflow.window.as_ref().ok_or("stock margin financial window missing")?.start.as_str())
        } else { None };
        let execution_frame = replay_frames.take(&replay_tables.execution_rows.table_id)?;
        counts.execution_table_read_count += 1;
        let symbols = manifest.execution_stream.symbols.clone();
        let session_frame = replay_frames.take(&replay_tables.execution_sessions.table_id)?;
        counts.session_table_read_count += 1;
        let session_windows = runtime_source_phase(control, "session_windows", || {
            session_windows_from_frame(&session_frame)
        })?;
        drop(session_frame);
        let execution_spill_lease = (execution_frame.height() > 65_536)
            .then(|| ReplaySpillStorage::new().map(Arc::new))
            .transpose()?;
        let (execution_row_count, timeline, wide_tables) =
            runtime_source_phase(control, "execution_frames", || {
                build_execution_frames_controlled(
                    &execution_frame,
                    &symbols,
                    &execution_stream,
                    &session_windows,
                    control,
                    execution_spill_lease.as_deref(),
                    sparse_prehistory_before,
                )
            })?;
        if execution_row_count == 0 {
            return Err("v3 runtime execution_rows is empty".to_string());
        }
        let execution_coverage_facts =
            runtime_source_phase(control, "execution_coverage_facts", || {
                build_execution_coverage_facts_controlled(
                    &execution_frame,
                    &timeline,
                    &symbols,
                    &execution_stream,
                    &session_windows,
                    control,
                )
            })?;
        // Coverage owns only the immutable identity/clock columns it needs.
        // Raw prices and binding columns must not overlap reference projection.
        drop(execution_frame);

        let mut tables = BTreeMap::new();
        for (name, frame) in wide_tables {
            tables.insert(
                name.to_string(),
                RuntimeMarketDataTable {
                    #[cfg(test)]
                    path: None,
                    row_count: frame.height(),
                    frame: Some(frame),
                    kind: RuntimeMarketDataTableKind::Ordinary,
                },
            );
        }
        tables.insert(
            "execution_timeline".to_string(),
            RuntimeMarketDataTable {
                #[cfg(test)]
                path: None,
                row_count: timeline.height(),
                frame: Some(timeline.clone()),
                kind: RuntimeMarketDataTableKind::Ordinary,
            },
        );

        let eligibility_mapping = if manifest.reference_streams.is_empty() {
            None
        } else {
            let table = replay_tables
                .eligibility_mapping
                .ok_or_else(|| "v3 runtime eligibility_mapping table is missing".to_string())?;
            let frame = match replay_frames.take(&table.table_id) {
                Ok(frame) => frame,
                Err(_error) if table.row_count == 0 => empty_frame_for_table(table)?,
                Err(error) => return Err(error),
            };
            counts.eligibility_table_read_count += 1;
            Some(frame)
        };
        let mut reference_projection_context = eligibility_mapping
            .as_ref()
            .map(|mapping| {
                runtime_source_phase(control, "reference_projection_context", || {
                    build_reference_projection_context(mapping, &timeline, &session_windows)
                })
            })
            .transpose()?;
        drop(eligibility_mapping);
        if requires_previous_source_session_proof {
            let context = reference_projection_context.as_mut()
                .ok_or("previous source session proof lacks reference projection context")?;
            for (window_key, table) in &replay_tables.source_sessions {
                let mut labels = if table.table_id == replay_tables.execution_sessions.table_id {
                    session_windows.iter().map(|window| window.session_label.clone()).collect::<Vec<_>>()
                } else {
                    let frame = replay_frames.take(&table.table_id)?;
                    counts.session_table_read_count += 1;
                    session_windows_from_frame(&frame)?.into_iter().map(|window| window.session_label).collect::<Vec<_>>()
                };
                labels.sort();
                if labels.windows(2).any(|pair| pair[0] == pair[1]) {
                    return Err("previous source session proof has duplicate source sessions".into());
                }
                context.source_sessions.insert((*window_key).to_owned(), labels);
            }
        }
        let mut reference_sources = Vec::with_capacity(manifest.reference_streams.len());
        for (reference, table) in replay_tables.reference_rows {
            let frame = replay_frames.take(&table.table_id)?;
            counts.reference_table_read_count += 1;
            let mut observer = ControlledProjectionOperationObserver { control };
            let feature_frames =
                runtime_source_phase(control, "base_reference_projection", || {
                    build_reference_frames_from_context_with_observer(
                        &frame,
                        reference,
                        reference_projection_context.as_ref().ok_or_else(|| {
                            "v3 runtime eligibility_mapping table is missing".to_string()
                        })?,
                        &[],
                        None,
                        &mut observer,
                    )
                })?;
            for (feature_name, feature_frame) in feature_frames {
                if tables.contains_key(&feature_name) {
                    return Err(format!(
                        "v3 runtime reference-derived field collides with an existing table: {feature_name}"
                    ));
                }
                if feature_name != reference.feature_id {
                    return Err(
                        "v3 runtime base load unexpectedly materialized a derived field"
                            .to_string(),
                    );
                }
                tables.insert(
                    feature_name,
                    RuntimeMarketDataTable {
                        #[cfg(test)]
                        path: None,
                        row_count: feature_frame.height(),
                        frame: Some(feature_frame),
                        kind: RuntimeMarketDataTableKind::ReferenceBase,
                    },
                );
            }
            reference_sources.push(RuntimeReferenceSource {
                reference: reference.clone(),
                frame,
            });
        }

        let reference_spill_lease = reference_projection_context
            .as_ref()
            .and_then(|context| context.spill_storage.clone());
        let reference_materialization = reference_projection_context.map(|projection_context| {
            Arc::new(RuntimeReferenceMaterializationState {
                projection_context: Arc::new(projection_context),
                sources: reference_sources,
            })
        });

        let projected_session_windows = if let Some(start) = sparse_prehistory_before {
            stock_margin_runtime_windows(&session_windows, &string_values(&timeline, "session_label")?, start)?
        } else if request.data_requirements.start_policy.as_deref() == Some("common_available")
            && execution_stream.bar_spec.unit == ContractBarUnitV1::Day
            && execution_stream.row_key_kind == MarketDataIndexKind::SessionLabel
        {
            common_available_runtime_windows(&session_windows, &string_values(&timeline, "session_label")?)?
        } else { session_windows.clone() };
        let adjustment_policy = match manifest.execution_stream.price_basis {
            BarPriceBasisV1::Raw => "raw",
            BarPriceBasisV1::SplitAdjusted => "split_adjusted",
            BarPriceBasisV1::SplitDividendAdjusted => "split_dividend_adjusted",
        };
        let mut source_hashes = BTreeMap::new();
        source_hashes.insert(
            "execution_rows".to_string(),
            manifest.tables.execution_rows.logical_rows_hash.clone(),
        );
        Ok(Self {
            content_hash: manifest.seal.content_hash.clone(),
            symbols,
            calendar: manifest.execution_stream.calendar_id.clone(),
            timezone: manifest.execution_stream.timezone.clone(),
            row_count: timeline_height(&tables)?,
            time_column: "Time".to_string(),
            execution_stream,
            session_windows: projected_session_windows,
            tables,
            lineage: MarketDataLineageV2 {
                provider: manifest.execution_stream.provider_id.clone(),
                source_hashes,
                point_in_time: true,
                adjustment_policy: adjustment_policy.to_string(),
            },
            execution_coverage_facts: Arc::new(execution_coverage_facts),
            reference_materialization,
            sealed_pre_session_proofs: BTreeMap::new(),
            effective_scoring_context: None,
            _source_spill_lease: replay_frames.spill_storage.clone(),
            _execution_spill_lease: execution_spill_lease,
            _reference_spill_lease: reference_spill_lease,
        })
    }

    pub(crate) fn slice_execution_coverage_facts(&mut self, first: usize, length: usize) -> Result<(), String> {
        let facts = &self.execution_coverage_facts;
        if facts.is_empty() {
            return Ok(());
        }
        let end = first.checked_add(length).ok_or("execution coverage slice overflow")?;
        if end > facts.len() || facts.session_indices.len() != facts.len() {
            return Err("execution coverage slice differs from timeline".to_string());
        }
        if first == 0 && end == facts.len() {
            return Ok(());
        }
        self.execution_coverage_facts = Arc::new(ExecutionCoverageFacts {
            source_rows: RowHistory::from_slice(&facts.source_rows.as_slice()[first..end])?,
            session_indices: RowHistory::from_slice(&facts.session_indices.as_slice()[first..end])?,
            sessions: facts.sessions.clone(),
            source_columns: facts.source_columns.clone(),
        });
        Ok(())
    }

    pub(crate) fn build_coverage_facts(
        &self,
        request_hash: &str,
        manifest: &MarketDataBundleV3,
    ) -> Result<RuntimeCoverageFactsV1, String> {
        let timeline = self
            .tables
            .get("execution_timeline")
            .and_then(|table| table.frame.as_ref())
            .ok_or_else(|| "v3 runtime coverage execution timeline is missing".to_string())?;
        let timeline_sessions = string_values(timeline, "session_label")?;
        if timeline_sessions.len() != self.execution_coverage_facts.len() {
            return Err("v3 runtime coverage execution grid length mismatch".to_string());
        }
        let mut streams = BTreeMap::new();
        streams.insert(
            self.execution_stream.stream_id.clone(),
            CoverageStreamFactsV1 {
                stream_role: "execution".to_string(),
                calendar_id: self.calendar.clone(),
                timezone: self.timezone.clone(),
                records: self.execution_coverage_facts.materialize()?,
            },
        );

        let timeline_opens = self
            .session_windows
            .iter()
            .map(|session| {
                (
                    session.session_label.as_str(),
                    session.open_timestamp.as_str(),
                )
            })
            .collect::<HashMap<_, _>>();
        for reference in &manifest.reference_streams {
            let projected = self
                .tables
                .get(&reference.feature_id)
                .and_then(|table| table.frame.as_ref())
                .ok_or_else(|| {
                    format!(
                        "v3 runtime coverage projected reference is missing: {}",
                        reference.feature_id
                    )
                })?;
            let projected_eligible =
                bool_values(projected, &format!("{}__eligible", reference.feature_id))?;
            let projected_source_ids = optional_string_values(projected, "source_row_id")?;
            let projected_events =
                optional_coverage_timestamp_strings(projected, "event_timestamp")?;
            let projected_available =
                optional_coverage_timestamp_strings(projected, "available_timestamp")?;
            let mapping_rows =
                self.reference_materialization
                    .as_ref()
                    .and_then(|materialization| {
                        materialization
                            .projection_context
                            .mappings_by_feature
                            .get(&reference.feature_id)
                    });
            let max_age = Some(reference.availability_identity.max_age().to_string());
            let mut records = Vec::with_capacity(timeline_sessions.len());
            for index in 0..timeline_sessions.len() {
                let session = &timeline_sessions[index];
                let mapping = mapping_rows.and_then(|rows| {
                    rows.iter().find(|row| {
                        row.destination_session_label.as_deref() == Some(session.as_str())
                    })
                });
                let destination_open = mapping
                    .and_then(|row| row.destination_open_timestamp.clone())
                    .or_else(|| {
                        timeline_opens
                            .get(session.as_str())
                            .map(|value| (*value).to_string())
                    });
                let source_id = projected_source_ids[index].clone();
                let event = projected_events[index].clone();
                let available = projected_available[index].clone();
                let observed_age_seconds = match (&destination_open, &available) {
                    (Some(open), Some(available)) => observed_age_seconds(open, available),
                    _ => None,
                };
                records.push(CoverageDecisionFactV1 {
                    session_label: session.clone(),
                    decision_cutoff_timestamp: mapping
                        .and_then(|row| row.order_cutoff_timestamp.clone()),
                    destination_open_timestamp: destination_open,
                    projection_status: if projected_eligible[index] {
                        "usable".to_string()
                    } else {
                        "unavailable".to_string()
                    },
                    reason: mapping.map(|row| row.reason.clone()),
                    selected_source_row_id: source_id,
                    selected_event_timestamp: event,
                    selected_available_timestamp: available,
                    declared_max_age: max_age.clone(),
                    observed_age_seconds,
                    expectation_status: "unknown".to_string(),
                });
            }
            streams.insert(
                reference.feature_id.clone(),
                CoverageStreamFactsV1 {
                    stream_role: "reference".to_string(),
                    calendar_id: reference.calendar_id.clone(),
                    timezone: reference.timezone.clone(),
                    records,
                },
            );
        }

        let mut table_logical_hashes = BTreeMap::new();
        table_logical_hashes.insert(
            manifest.tables.execution_rows.table_id.clone(),
            manifest.tables.execution_rows.logical_rows_hash.clone(),
        );
        for table in manifest.tables.reference_rows.values() {
            table_logical_hashes.insert(table.table_id.clone(), table.logical_rows_hash.clone());
        }
        for table in manifest.tables.session_windows.values() {
            table_logical_hashes.insert(table.table_id.clone(), table.logical_rows_hash.clone());
        }
        if let Some(table) = &manifest.tables.eligibility_mapping {
            table_logical_hashes.insert(table.table_id.clone(), table.logical_rows_hash.clone());
        }
        RuntimeCoverageFactsV1 {
            schema_version: RUNTIME_COVERAGE_FACTS_SCHEMA_VERSION.to_string(),
            contract_id: RUNTIME_COVERAGE_FACTS_CONTRACT_ID.to_string(),
            request_hash: request_hash.to_string(),
            bundle_id: manifest.bundle_id.clone(),
            bundle_content_hash: manifest.seal.content_hash.clone(),
            table_logical_hashes,
            execution_stream_id: self.execution_stream.stream_id.clone(),
            execution_decision_grid: self.execution_coverage_facts.materialize()?,
            streams,
            coverage_facts_hash: String::new(),
        }
        .finalize()
    }

    #[cfg(test)]
    pub(crate) fn source_domain_plan_key(
        &self,
        request: &EngineRequestV2,
        seed_context: Option<&EvaluationSeedContext>,
    ) -> Result<String, String> {
        self.source_domain_plan_key_for_context(
            request,
            seed_context,
            self.effective_scoring_context.as_ref(),
        )
    }

    /// Compute the existing cache identity without copying immutable source rows.
    pub(crate) fn source_domain_plan_key_for_context(
        &self,
        request: &EngineRequestV2,
        seed_context: Option<&EvaluationSeedContext>,
        effective_scoring_context: Option<&EffectiveScoringContextV1>,
    ) -> Result<String, String> {
        let specs = materialized_source_domain_specs(request)?;
        if seed_context.is_none() {
            return serde_json::to_string(&(self.content_hash.as_str(), specs))
                .map_err(|error| format!("v3 runtime source-domain plan key failed: {error}"));
        }
        let key = seed_context.map(|context| {
            serde_json::json!({
                "version": "evaluation-seed-context.v1",
                "mode": context.mode,
                "domain": "source",
                "history_start": context.history_start,
                "scoring_start": context.scoring_start,
                "scoring_end": context.scoring_end,
                "computation_start": context.computation_start,
            })
        });
        let effective_context_identity = effective_scoring_context
            .map(EffectiveScoringContextV1::cache_identity)
            .transpose()?;
        serde_json::to_string(&(
            self.content_hash.as_str(),
            specs,
            key,
            effective_context_identity,
        ))
        .map_err(|error| format!("v3 runtime source-domain plan key failed: {error}"))
    }

    /// Read original observation sessions from verified V3 tables. A scheduled close
    /// may use information published after that destination's opening auction.
    pub(crate) fn window_reference_histories(
        &self, request: &EngineRequestV2, seed: Option<&EvaluationSeedContext>,
    ) -> Result<BTreeMap<String, WindowReferenceHistory>, String> {
        let mut histories = BTreeMap::new();
        if request.data_requirements.external_features.is_empty() { return Ok(histories); }
        let state = self.reference_materialization.as_ref().ok_or("event window requires sealed reference sources")?;
        let specs = materialized_source_domain_specs(request)?;
        for source in &state.sources {
            let id = &source.reference.feature_id;
            let frame = &source.frame;
            let dates = reference_string_column(frame,"source_session_label")?;
            let dates = dates.str().map_err(|e|e.to_string())?;
            let ids = reference_string_column(frame,"source_row_id")?;
            let ids = ids.str().map_err(|e|e.to_string())?;
            let events = reference_timestamp_column(frame,"event_timestamp")?;
            let events = events.i64().map_err(|e|e.to_string())?;
            let available = reference_timestamp_column(frame,"available_timestamp")?;
            let available = available.i64().map_err(|e|e.to_string())?;
            let raw = backed_float_values(frame,"value")?;
            let seeded = backed_source_domain_values(&raw,available,&state.projection_context,seed)?;
            let local_specs = specs.iter().filter(|f|f.evaluation_domain.as_ref().is_some_and(|d|d.feature_id()==id)).cloned().collect::<Vec<_>>();
            let fields = compute_reference_source_fields(&source.reference,&seeded,&seeded,dates,&local_specs)?;
            let mut rows = BTreeMap::new();
            let mut previous = None;
            for row in 0..frame.height() {
                let label = dates.get(row).ok_or("reference session missing")?;
                let event = events.get(row).ok_or("reference observation clock missing")?;
                let published = available.get(row).ok_or("reference availability clock missing")?;
                if published < event || previous.is_some_and(|(date,t)|label<=date || published<t) {
                    return Err(format!("event window requires ordered point-in-time daily reference observations: {id}"));
                }
                previous=Some((label,published));
                rows.insert(label.to_owned(),(row,ids.get(row).ok_or("reference row id missing")?.to_owned(),event,published));
            }
            let labels = (0..frame.height()).map(|i| dates.get(i).map(str::to_owned).ok_or("reference session missing")).collect::<Result<Vec<_>,_>>()?;
            let raw = (0..frame.height()).map(|i| available.get(i)).collect::<Vec<_>>();
            // Source-domain computation uses the same raw series as both its ID and close.
            let clocks = crate::computed_fields::availability::derived_clocks(
                BTreeMap::from([(id.clone(),raw.clone()),("close".into(),raw)]), &labels, &local_specs,
                &fields, 1, reference_calendar(&source.reference, &local_specs)?.as_ref().map(std::slice::from_ref),
            )?;
            histories.insert(id.clone(),WindowReferenceHistory { fields,rows,clocks });
        }
        Ok(histories)
    }

    pub(crate) fn release_reference_source_frames(&mut self) {
        let Some(state) = self.reference_materialization.as_ref() else {
            return;
        };
        if state.sources.is_empty() {
            return;
        }
        // Coverage checks retain the sealed mapping context; execution no longer
        // needs raw reference frames once all source-domain plans are prepared.
        self.reference_materialization = Some(Arc::new(RuntimeReferenceMaterializationState {
            projection_context: Arc::clone(&state.projection_context),
            sources: Vec::new(),
        }));
    }

    pub(crate) fn materialize_source_domain_fields_with_counts(
        &self,
        request: &EngineRequestV2,
        seed_context: Option<&EvaluationSeedContext>,
        counts: &mut RuntimeMarketDataOperationCounts,
    ) -> Result<Self, String> {
        let computed_specs = materialized_source_domain_specs(request)?;
        let mut bundle = self.clone();
        bundle
            .tables
            .retain(|_, table| table.kind != RuntimeMarketDataTableKind::ReferenceDerived);
        if computed_specs.is_empty() {
            return Ok(bundle);
        }

        let state = self.reference_materialization.as_ref().ok_or_else(|| {
            "v3 runtime source-domain fields require sealed reference streams".to_string()
        })?;
        let reference_feature_ids = state
            .sources
            .iter()
            .map(|source| source.reference.feature_id.as_str())
            .collect::<BTreeSet<_>>();
        for spec in &computed_specs {
            let domain = spec.evaluation_domain.as_ref().ok_or_else(|| {
                "v3 runtime source-domain materializer received an execution field".to_string()
            })?;
            if !reference_feature_ids.contains(domain.feature_id()) {
                return Err(format!(
                    "v3 runtime computed field {} references an undeclared reference stream: {}",
                    spec.name,
                    domain.feature_id()
                ));
            }
        }

        counts.source_domain_materialization_count += 1;
        // A plan owns its own files; unrelated parameter plans must not consume
        // one shared sequence limit or retain each other's discarded scratch.
        let mut projection_context = (*state.projection_context).clone();
        if projection_context.spill_storage.is_some() {
            projection_context.spill_storage = Some(Arc::new(ReplaySpillStorage::new()?));
            bundle._reference_spill_lease = projection_context.spill_storage.clone();
        }
        for source in &state.sources {
            let reference_specs = computed_specs
                .iter()
                .filter(|spec| {
                    spec.evaluation_domain
                        .as_ref()
                        .is_some_and(|domain| domain.feature_id() == source.reference.feature_id)
                })
                .cloned()
                .collect::<Vec<_>>();
            if reference_specs.is_empty() {
                continue;
            }
            counts.source_domain_feature_compute_count += 1;
            let mut observer = NoopProjectionOperationObserver;
            let mut feature_frames = build_reference_frames_from_context_with_observer(
                &source.frame,
                &source.reference,
                &projection_context,
                &reference_specs,
                seed_context,
                &mut observer,
            )?;
            feature_frames.remove(&source.reference.feature_id);
            for (feature_name, feature_frame) in feature_frames {
                if bundle.tables.contains_key(&feature_name) {
                    return Err(format!(
                        "v3 runtime reference-derived field collides with an existing table: {feature_name}"
                    ));
                }
                bundle.tables.insert(
                    feature_name,
                    RuntimeMarketDataTable {
                        #[cfg(test)]
                        path: None,
                        row_count: feature_frame.height(),
                        frame: Some(feature_frame),
                        kind: RuntimeMarketDataTableKind::ReferenceDerived,
                    },
                );
            }
        }
        Ok(bundle)
    }

    pub(crate) fn issue_sealed_pre_session_proof(
        &mut self,
        request: &EngineRequestV2,
    ) -> Result<(), String> {
        let dependency_fields =
            crate::engine_request::v3_deferred_reference_dependency_fields(request);
        let requirement = request.simulation.risk.get("requires_previous_source_session_proof");
        if requirement.is_some_and(|value| value != &serde_json::json!(true)) {
            return Err("previous source session proof requirement must be true".into());
        }
        if dependency_fields.is_empty() {
            return if requirement.is_some() {
                Err("previous source session proof has no deferred reference dependencies".into())
            } else { Ok(()) };
        }
        let computed_specs = materialized_source_domain_specs(request)?;
        let mut feature_by_field = BTreeMap::new();
        for field in &dependency_fields {
            let spec = computed_specs
                .iter()
                .find(|spec| spec.name.eq_ignore_ascii_case(field))
                .ok_or_else(|| {
                    format!(
                        "sealed pre-session proof dependency is not a materialized computed field: {field}"
                    )
                })?;
            let domain = spec.evaluation_domain.as_ref().ok_or_else(|| {
                format!("sealed pre-session proof dependency lacks reference domain: {field}")
            })?;
            feature_by_field.insert(field.to_lowercase(), domain.feature_id().to_string());
        }
        let mut skipped_first_rows = BTreeSet::new();
        if requirement.is_some() {
            let state = self.reference_materialization.as_ref()
                .ok_or("previous source session proof lacks sealed reference context")?;
            let context = &state.projection_context;
            let mut sessions = context.sessions.keys().cloned().collect::<Vec<_>>();
            sessions.sort();
            if let Some(first) = context.destination_row_indices.rows_by_session.keys().min() {
                if sessions.first() == Some(first) {
                    let signals = &request.strategy.decision_plan.signals;
                    let actions = request.simulation.fill_model.get("actions").and_then(serde_json::Value::as_array);
                    let rows = context.destination_row_indices.rows_by_session.get(first).expect("first session exists");
                    let all_non_actionable = rows.as_slice().iter().all(|row| {
                        let mut values = BTreeMap::new();
                        for field in feature_by_field.keys() {
                            let Some(column) = self.tables.get(field).and_then(|table| table.frame.as_ref())
                                .and_then(|frame| frame.column(field).ok()).and_then(|column| column.f64().ok()) else { return false; };
                            values.insert(field.clone(), column.get(*row));
                        }
                        actions.is_some_and(|actions| actions.iter().all(|action| {
                            if action.get("offset_bars").and_then(serde_json::Value::as_u64) != Some(0)
                                || action.get("price").and_then(serde_json::Value::as_str) != Some("open") { return true; }
                            let Some(signal) = action.get("signal").and_then(serde_json::Value::as_str).and_then(|name| signals.get(name)) else {
                                return action.get("signal").and_then(serde_json::Value::as_str) == Some("rebalance");
                            };
                            if action.get("action").and_then(serde_json::Value::as_str) == Some("apply_position_decision") {
                                return signal.get("missing").and_then(serde_json::Value::as_str) == Some("no_action")
                                    && signal.get("field").and_then(serde_json::Value::as_str)
                                        .and_then(|field| values.get(field)).is_some_and(|value| value.is_none_or(|value| !value.is_finite()));
                            }
                            condition_unknown_at_warmup(signal, &values)
                        }))
                    });
                    if all_non_actionable { skipped_first_rows.extend(rows.as_slice().iter().copied()); }
                }
            }
            for feature_id in feature_by_field.values().collect::<BTreeSet<_>>() {
                let source = state.sources.iter().find(|source| &source.reference.feature_id == feature_id)
                    .ok_or_else(|| format!("previous source session proof lacks sealed source: {feature_id}"))?;
                let source_sessions = context.source_sessions.get(&source.reference.session_window_table)
                    .ok_or_else(|| format!("previous source session proof lacks source calendar: {feature_id}"))?;
                let mappings = context.mappings_by_feature.get(feature_id)
                    .ok_or_else(|| format!("previous source session proof lacks mappings: {feature_id}"))?;
                let mut mappings_by_destination = HashMap::new();
                for mapping in mappings {
                    let Some(destination) = mapping.destination_session_label.as_deref() else { continue; };
                    if mappings_by_destination.insert(destination, mapping).is_some() {
                        return Err(format!("previous source session proof has duplicate mappings for {destination}"));
                    }
                }
                for (destination, rows) in &context.destination_row_indices.rows_by_session {
                    if rows.as_slice().iter().all(|row| skipped_first_rows.contains(row)) { continue; }
                    let mapping = mappings_by_destination.get(destination.as_str()).filter(|mapping| mapping.eligible)
                        .ok_or_else(|| format!("previous source session proof lacks eligible mapping for {destination}"))?;
                    verify_previous_session_labels(source_sessions, destination, &mapping.source_session_label)?;
                }
            }
        }
        for (field, feature_id) in &feature_by_field {
            let feature = request
                .data_requirements
                .external_features
                .iter()
                .find(|feature| feature.feature_id == *feature_id)
                .ok_or_else(|| {
                    format!(
                        "sealed pre-session proof dependency has no request feature identity: {feature_id}"
                    )
                })?;
            if !matches!(
                feature.alignment.policy_version,
                crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
            ) || !feature.alignment.valid_asof_selection()
                || feature.alignment.order_cutoff.comparison
                    != crate::engine_request::EXTERNAL_FEATURE_ORDER_CUTOFF_COMPARISON
            {
                return Err(format!(
                    "sealed pre-session proof dependency {} is not an as-of bounded reference",
                    field
                ));
            }
            let table_name = field.to_lowercase();
            let table = self.tables.get(&table_name).ok_or_else(|| {
                format!(
                    "sealed pre-session proof dependency is not materialized: {}",
                    field
                )
            })?;
            if table.kind != RuntimeMarketDataTableKind::ReferenceDerived
                || table.row_count != self.row_count
            {
                return Err(format!(
                    "sealed pre-session proof dependency table is not a complete reference projection: {}",
                    field
                ));
            }
            let frame = table.frame.as_ref().ok_or_else(|| {
                format!("sealed pre-session proof dependency frame is unavailable: {field}")
            })?;
            let eligible_name = format!("{table_name}__eligible");
            let eligible = frame
                .column(&eligible_name)
                .map_err(|error| {
                    format!("sealed pre-session proof eligibility column missing: {error}")
                })?
                .bool()
                .map_err(|error| {
                    format!("sealed pre-session proof eligibility type invalid: {error}")
                })?;
            if eligible.iter().enumerate().any(|(row, value)| !skipped_first_rows.contains(&row) && value != Some(true)) {
                return Err(format!(
                    "sealed pre-session proof dependency has missing, stale, or late mapping: {}",
                    field
                ));
            }
            for evidence_column in ["source_row_id", "event_timestamp", "available_timestamp"] {
                let column = frame.column(evidence_column).map_err(|error| {
                    format!(
                        "sealed pre-session proof evidence column missing for {}: {}",
                        field, error
                    )
                })?;
                let nulls = column.is_null();
                if nulls.iter().enumerate().any(|(row, is_null)| is_null == Some(true) && !skipped_first_rows.contains(&row)) {
                    return Err(format!(
                        "sealed pre-session proof evidence is incomplete for {}: {}",
                        field, evidence_column
                    ));
                }
            }
        }
        self.sealed_pre_session_proofs.insert(
            request.request_hash.clone(),
            SealedPreSessionProofToken {
                request_hash: request.request_hash.clone(),
                content_hash: self.content_hash.clone(),
                dependency_fields,
            },
        );
        Ok(())
    }

    pub(crate) fn verify_sealed_pre_session_proof(
        &self,
        request: &EngineRequestV2,
    ) -> Result<(), String> {
        self.sealed_pre_session_proofs
            .get(&request.request_hash)
            .ok_or_else(|| "sealed pre-session proof capability is missing".to_string())?
            .verify_binding(request, self)
    }

    /// Resolve original sealed mapping only for a session with an actual open action.
    pub(crate) fn preopen_reference_action_evidence(
        &self, request: &EngineRequestV2, destination: &str,
    ) -> Result<Vec<serde_json::Value>, String> {
        self.verify_sealed_pre_session_proof(request)?;
        let fields = crate::engine_request::v3_deferred_reference_dependency_fields(request);
        let specs = materialized_source_domain_specs(request)?;
        let features = fields.iter().map(|field| {
            specs.iter().find(|spec| spec.name.eq_ignore_ascii_case(field))
                .and_then(|spec| spec.evaluation_domain.as_ref())
                .map(|domain| domain.feature_id().to_string())
                .ok_or_else(|| format!("preopen action lacks reference source for {field}"))
        }).collect::<Result<BTreeSet<_>, _>>()?;
        let state = self.reference_materialization.as_ref().ok_or("preopen action has no sealed mapping")?;
        let mut evidence = Vec::new();
        for feature in features {
            let rows = state.projection_context.mappings_by_feature.get(&feature)
                .ok_or_else(|| format!("preopen action has no mapping for {feature}"))?;
            let matching = rows.iter().filter(|row| row.destination_session_label.as_deref() == Some(destination)).collect::<Vec<_>>();
            if matching.len() != 1 || !matching[0].eligible {
                return Err(format!("preopen action has no unique eligible mapping for {feature} on {destination}"));
            }
            let row = matching[0];
            let cutoff = row.order_cutoff_timestamp.as_deref().ok_or("preopen action cutoff missing")?;
            let open = row.destination_open_timestamp.as_deref().ok_or("preopen action destination open missing")?;
            let event_ns = crate::bar_aggregation::parse_utc_nanos(&row.selected_event_timestamp).map_err(|e| e.to_string())?;
            let available_ns = crate::bar_aggregation::parse_utc_nanos(&row.selected_available_timestamp).map_err(|e| e.to_string())?;
            let cutoff_ns = crate::bar_aggregation::parse_utc_nanos(cutoff).map_err(|e| e.to_string())?;
            let open_ns = crate::bar_aggregation::parse_utc_nanos(open).map_err(|e| e.to_string())?;
            if row.source_row_id.is_empty() || event_ns > available_ns || available_ns > cutoff_ns || cutoff_ns >= open_ns {
                return Err(format!("preopen action mapping violates cutoff for {feature} on {destination}"));
            }
            evidence.push(serde_json::json!({"feature_id":feature,"destination_session":destination,
                "source_row_id":row.source_row_id,"source_event_timestamp":row.selected_event_timestamp,
                "source_available_timestamp":row.selected_available_timestamp,"order_cutoff_timestamp":cutoff,
                "destination_open_timestamp":open}));
        }
        Ok(evidence)
    }
}

fn materialized_source_domain_specs(
    request: &EngineRequestV2,
) -> Result<Vec<ComputedFieldSpec>, String> {
    materialize_computed_field_specs(
        &request.strategy.decision_plan.computed_fields,
        &request.workflow.resolved_parameters,
    )
    .map(|specs| {
        specs
            .into_iter()
            .filter(|spec| spec.evaluation_domain.is_some())
            .collect()
    })
    .map_err(|error| format!("v3 runtime computed field contract is invalid: {error}"))
}

pub(crate) fn validate_v3_reference_identity_binding(
    request: &EngineRequestV2,
    manifest: &MarketDataBundleV3,
) -> Result<(), String> {
    let requested = &request.data_requirements.external_features;
    let sealed = &manifest.reference_streams;
    if requested.len() != sealed.len() {
        return Err(format!(
            "v3 reference identity cardinality does not match EngineRequest: requested={}, sealed={}",
            requested.len(),
            sealed.len()
        ));
    }

    let requested_ids = requested
        .iter()
        .map(|feature| feature.feature_id.as_str())
        .collect::<BTreeSet<_>>();
    if requested_ids.len() != requested.len() {
        return Err(
            "v3 reference identity contains duplicate EngineRequest feature_id".to_string(),
        );
    }
    let sealed_ids = sealed
        .iter()
        .map(|stream| stream.feature_id.as_str())
        .collect::<BTreeSet<_>>();
    if sealed_ids.len() != sealed.len() {
        return Err("v3 reference identity contains duplicate sealed feature_id".to_string());
    }

    for (index, (feature, stream)) in requested.iter().zip(sealed).enumerate() {
        if feature.feature_id != stream.feature_id
            || stream.feature_identity.feature_id != stream.feature_id
        {
            return Err(format!(
                "v3 reference identity order does not match EngineRequest at index {index}: requested={}, sealed={}",
                feature.feature_id, stream.feature_id
            ));
        }
        let requested_identity = feature
            .result_identity_value()
            .map_err(|error| format!("v3 reference identity is invalid: {error}"))?;
        let sealed_identity = serde_json::to_value(&stream.feature_identity)
            .map_err(|error| format!("v3 sealed reference identity is invalid: {error}"))?;
        if requested_identity != sealed_identity {
            return Err(format!(
                "v3 reference identity does not match EngineRequest at index {index}: {}",
                feature.feature_id
            ));
        }
    }
    Ok(())
}

struct ExecutionRequestIdentity<'a> {
    stream: &'a crate::engine_request::BarStreamV1,
    provider: &'a str,
    symbols: &'a [String],
    calendar: &'a str,
    timezone: &'a str,
    session_scope: crate::engine_request::BarSessionScopeV1,
    price_basis: BarPriceBasisV1,
}

fn runtime_execution_stream_from_v3(
    request: ExecutionRequestIdentity<'_>,
    sealed: &crate::market_data_kernel::ExecutionStream,
) -> Result<MarketDataExecutionStreamV2, String> {
    use crate::engine_request::{
        BarAggregationKindV1, BarPriceTypeV1, BarStreamSourceV1, ContractBarAlignmentV1,
    };

    let unit = match sealed.bar_spec.unit.as_str() {
        "minute" => ContractBarUnitV1::Minute,
        "hour" => ContractBarUnitV1::Hour,
        "day" => ContractBarUnitV1::Day,
        "week" | "month" | "session" => {
            return Err(
                "v3 runtime calendar-period execution requires an explicit derived stream"
                    .to_string(),
            )
        }
        _ => return Err("v3 runtime sealed bar unit is invalid".to_string()),
    };
    let sealed_bar_spec = ContractBarSpecV1 {
        aggregation: match sealed.bar_spec.aggregation.as_str() {
            "time" => BarAggregationKindV1::Time,
            _ => return Err("v3 runtime sealed aggregation is invalid".to_string()),
        },
        step: u32::try_from(sealed.bar_spec.step)
            .ok()
            .filter(|step| *step > 0)
            .ok_or_else(|| "v3 runtime sealed bar step is invalid".to_string())?,
        unit,
        price_type: match sealed.bar_spec.price_type.as_str() {
            "last" => BarPriceTypeV1::Last,
            _ => return Err("v3 runtime sealed price type is invalid".to_string()),
        },
        alignment: ContractBarAlignmentV1::SessionOpen,
    };
    let request_source_matches = matches!(
        &request.stream.source,
        BarStreamSourceV1::External { provider_id } if provider_id == &sealed.provider_id
    );
    let canonical_columns = request.stream.timestamp_semantics.bar_open_time_column
        == "bar_open_timestamp"
        && request.stream.timestamp_semantics.bar_close_time_column == "bar_close_timestamp"
        && request.stream.timestamp_semantics.available_time_column == "available_timestamp"
        && request.stream.timestamp_semantics.session_label_column == "session_label";
    if !request_source_matches
        || request.provider != sealed.provider_id
        || request.stream.stream_id != sealed.stream_id
        || request.symbols != sealed.symbols
        || request.calendar != sealed.calendar_id
        || request.timezone != sealed.timezone
        || request.session_scope != sealed.session_scope
        || request.price_basis != sealed.price_basis
        || request.stream.bar_spec != sealed_bar_spec
        || request.stream.timestamp_semantics.timestamp_convention
            != sealed.timestamp_semantics.timestamp_convention
        || request.stream.timestamp_semantics.interval_boundary
            != sealed.timestamp_semantics.interval_boundary
        || request.stream.timestamp_semantics.availability_policy
            != sealed.timestamp_semantics.availability_policy
        || !canonical_columns
    {
        return Err("v3 runtime execution identity does not match EngineRequest".to_string());
    }

    Ok(MarketDataExecutionStreamV2 {
        stream_id: sealed.stream_id.clone(),
        role: MarketDataExecutionRoleV2::Execution,
        source: MarketDataExternalSourceV2 {
            kind: MarketDataExternalSourceKindV2::External,
            provider_id: sealed.provider_id.clone(),
        },
        session_scope: sealed.session_scope,
        row_key_kind: if sealed_bar_spec.unit == ContractBarUnitV1::Day {
            MarketDataIndexKind::SessionLabel
        } else {
            MarketDataIndexKind::EventTimestamp
        },
        bar_spec: sealed_bar_spec,
        timestamp_semantics: MarketDataTimestampSemanticsV2 {
            timestamp_convention: sealed.timestamp_semantics.timestamp_convention,
            interval_boundary: sealed.timestamp_semantics.interval_boundary,
            external_execution_sequence_column: "external_execution_sequence".to_string(),
            bar_open_time_column: "bar_open_timestamp".to_string(),
            bar_close_time_column: "bar_close_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
            session_label_column: "session_label".to_string(),
            availability_policy: sealed.timestamp_semantics.availability_policy,
        },
        timeline_table: "execution_timeline".to_string(),
        ohlcv_tables: MarketDataOhlcvBindingsV2 {
            open: "open".to_string(),
            high: "high".to_string(),
            low: "low".to_string(),
            close: "close".to_string(),
            volume: "volume".to_string(),
        },
    })
}

fn timeline_height(tables: &BTreeMap<String, RuntimeMarketDataTable>) -> Result<usize, String> {
    tables
        .get("execution_timeline")
        .map(|table| table.row_count)
        .ok_or_else(|| "v3 runtime execution timeline is missing".to_string())
}

/// Bind the tables once so the replay collector and consumers use the same dependencies.
struct RuntimeReplayTables<'a> {
    execution_rows: &'a TableSpec,
    execution_sessions: &'a TableSpec,
    reference_rows: Vec<(&'a ReferenceStream, &'a TableSpec)>,
    source_sessions: BTreeMap<&'a str, &'a TableSpec>,
    eligibility_mapping: Option<&'a TableSpec>,
}

impl<'a> RuntimeReplayTables<'a> {
    fn from_manifest(
        manifest: &'a MarketDataBundleV3,
        requires_previous_source_session_proof: bool,
    ) -> Result<Self, String> {
        let execution_sessions = manifest.tables.session_windows
            .get(&manifest.execution_stream.session_window_table)
            .ok_or("v3 runtime execution session table is missing")?;
        let mut reference_rows = Vec::with_capacity(manifest.reference_streams.len());
        let mut source_sessions = BTreeMap::new();
        for reference in &manifest.reference_streams {
            let rows = manifest.tables.reference_rows.get(&reference.feature_id)
                .ok_or_else(|| format!("v3 runtime reference table is missing: {}", reference.feature_id))?;
            reference_rows.push((reference, rows));
            if requires_previous_source_session_proof {
                let key = reference.session_window_table.as_str();
                let sessions = manifest.tables.session_windows.get(key)
                    .ok_or_else(|| format!("previous source session proof lacks source session table: {key}"))?;
                source_sessions.insert(key, sessions);
            }
        }
        Ok(Self {
            execution_rows: &manifest.tables.execution_rows,
            execution_sessions,
            reference_rows,
            source_sessions,
            eligibility_mapping: manifest.tables.eligibility_mapping.as_ref(),
        })
    }

    fn table_ids(&self) -> BTreeSet<String> {
        [self.execution_rows, self.execution_sessions]
            .into_iter()
            .chain(self.reference_rows.iter().map(|(_, rows)| *rows))
            .chain(self.source_sessions.values().copied())
            .chain(self.eligibility_mapping)
            .map(|table| table.table_id.clone())
            .collect()
    }
}

struct RuntimeReplayFrameCollector<'a> {
    wanted_table_ids: BTreeSet<String>,
    frames: BTreeMap<String, DataFrame>,
    spill_files: BTreeMap<String, Vec<std::path::PathBuf>>,
    spill_storage: Option<Arc<ReplaySpillStorage>>,
    next_spill_sequence: usize,
    retained_byte_budget: usize,
    control: Option<RuntimeReplayControl<'a>>,
    validated_rows: usize,
    fanout: Option<&'a mut dyn MarketDataBundleV3ReplayBatchConsumer>,
}

impl RuntimeReplayFrameCollector<'_> {
    fn new(wanted_table_ids: BTreeSet<String>) -> Self {
        Self {
            wanted_table_ids,
            frames: BTreeMap::new(),
            spill_files: BTreeMap::new(),
            spill_storage: None,
            next_spill_sequence: 0,
            retained_byte_budget: retained_source_byte_budget(),
            control: None,
            validated_rows: 0,
            fanout: None,
        }
    }

    fn spill(&mut self, table_id: &str, mut frame: DataFrame) -> Result<(), String> {
        if self.spill_storage.is_none() {
            self.spill_storage = Some(Arc::new(ReplaySpillStorage::new()?));
        }
        let path = self
            .spill_storage
            .as_ref()
            .unwrap()
            .write(self.next_spill_sequence, &mut frame)?;
        self.next_spill_sequence = self
            .next_spill_sequence
            .checked_add(1)
            .ok_or("runtime source spill sequence overflow")?;
        self.spill_files
            .entry(table_id.to_string())
            .or_default()
            .push(path);
        Ok(())
    }

    fn retain_validated_frame(&mut self, table_id: &str, frame: DataFrame) -> Result<(), String> {
        self.checkpoint()?;
        if frame.estimated_size() > RETAINED_SOURCE_BYTE_BUDGET || frame.width() > 256 {
            return Err("runtime_source_resource_error: source batch exceeds transient byte or column budget".into());
        }
        let retained = self
            .frames
            .values()
            .map(DataFrame::estimated_size)
            .sum::<usize>();
        if self.spill_storage.is_some()
            || retained
                .checked_add(frame.estimated_size())
                .is_none_or(|bytes| bytes > self.retained_byte_budget)
        {
            // Once spilled, future batches go directly to disk. No full owned
            // history is reconstructed in the collector's heap frame map.
            for (id, buffered) in std::mem::take(&mut self.frames) {
                self.checkpoint()?;
                self.spill(&id, buffered)?;
            }
            self.spill(table_id, frame)?;
        } else if let Some(existing) = self.frames.get_mut(table_id) {
            existing
                .vstack_mut_owned(frame)
                .map_err(|error| error.to_string())?;
        } else {
            self.frames.insert(table_id.to_string(), frame);
        }
        self.checkpoint()
    }

    fn take(&mut self, table_id: &str) -> Result<DataFrame, String> {
        if let Some(paths) = self.spill_files.remove(table_id) {
            let mut result: Option<DataFrame> = None;
            for path in paths {
                self.checkpoint()?;
                let frame = read_mapped_source_block(&path)?;
                if let Some(existing) = &mut result {
                    existing
                        .vstack_mut_owned(frame)
                        .map_err(|error| error.to_string())?;
                } else {
                    result = Some(frame);
                }
            }
            return result
                .ok_or_else(|| format!("v3 runtime replay did not provide table: {table_id}"));
        }
        self.frames
            .remove(table_id)
            .ok_or_else(|| format!("v3 runtime replay did not provide table: {table_id}"))
    }
}

fn runtime_source_phase<T>(
    control: Option<RuntimeReplayControl<'_>>,
    phase: &str,
    work: impl FnOnce() -> Result<T, String>,
) -> Result<T, String> {
    let boundary = |state: &str| -> Result<(), String> {
        if let Some(control) = control {
            if (control.canceled)() {
                return Err("runtime_source_preparation_canceled".into());
            }
            (control.phase_progress)(phase, state);
            if (control.canceled)() {
                return Err("runtime_source_preparation_canceled".into());
            }
        }
        Ok(())
    };
    boundary("started")?;
    let result = work()?;
    boundary("completed")?;
    Ok(result)
}

impl MarketDataBundleV3ReplayBatchConsumer for RuntimeReplayFrameCollector<'_> {
    fn phase_progress(&mut self, phase: &str, state: &str) -> Result<(), String> {
        self.checkpoint()?;
        if let Some(control) = self.control {
            (control.phase_progress)(phase, state);
        }
        self.checkpoint()
    }
    fn checkpoint(&mut self) -> Result<(), String> {
        if self.control.is_some_and(|control| (control.canceled)()) {
            return Err("runtime_source_preparation_canceled".into());
        }
        Ok(())
    }
    fn consume_validated_batch(
        &mut self,
        spec: &TableSpec,
        batch: &RecordBatch,
    ) -> Result<(), String> {
        if let Some(consumer) = self.fanout.as_deref_mut() {
            consumer.checkpoint()?;
            consumer.consume_validated_batch(spec, batch)?;
        }
        if self.wanted_table_ids.contains(&spec.table_id) {
            let frame = validated_record_batch_to_frame(batch)?;
            self.retain_validated_frame(&spec.table_id, frame)?;
        }
        self.validated_rows += batch.num_rows();
        if let Some(control) = self.control {
            (control.progress)(&spec.table_id, self.validated_rows);
        }
        Ok(())
    }
}

fn validated_record_batch_to_frame(batch: &RecordBatch) -> Result<DataFrame, String> {
    let columns = batch
        .schema_ref()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(|(field, array)| {
            let name = field.name().as_str().into();
            let series = match field.data_type() {
                ArrowDataType::Utf8 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or_else(|| format!("{} is not Arrow utf8", field.name()))?
                        .iter()
                        .map(|value| value.map(str::to_string))
                        .collect::<Vec<_>>();
                    Series::new(name, values)
                }
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, timezone)
                    if timezone.as_deref() == Some("UTC") =>
                {
                    let values = array
                        .as_any()
                        .downcast_ref::<TimestampNanosecondArray>()
                        .ok_or_else(|| format!("{} is not Arrow timestamp[ns, UTC]", field.name()))?
                        .iter()
                        .collect::<Vec<_>>();
                    Series::new(name, values)
                        .cast(&DataType::Datetime(
                            TimeUnit::Nanoseconds,
                            Some(TimeZone::UTC),
                        ))
                        .map_err(|error| error.to_string())?
                }
                ArrowDataType::Float64 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .ok_or_else(|| format!("{} is not Arrow float64", field.name()))?
                        .iter()
                        .collect::<Vec<_>>();
                    Series::new(name, values)
                }
                ArrowDataType::Int64 => {
                    let values = array
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .ok_or_else(|| format!("{} is not Arrow int64", field.name()))?
                        .iter()
                        .collect::<Vec<_>>();
                    Series::new(name, values)
                }
                ArrowDataType::Boolean => {
                    let values = array
                        .as_any()
                        .downcast_ref::<BooleanArray>()
                        .ok_or_else(|| format!("{} is not Arrow bool", field.name()))?
                        .iter()
                        .collect::<Vec<_>>();
                    Series::new(name, values)
                }
                other => {
                    return Err(format!(
                        "{} uses unsupported replay Arrow type: {other}",
                        field.name()
                    ))
                }
            };
            Ok(series.into())
        })
        .collect::<Result<Vec<Column>, String>>()?;
    DataFrame::new(batch.num_rows(), columns).map_err(|error| error.to_string())
}

fn empty_frame_for_table(spec: &TableSpec) -> Result<DataFrame, String> {
    let columns = spec
        .ordered_fields
        .iter()
        .map(|field| {
            let data_type = match field.arrow_type.as_str() {
                "utf8" => DataType::String,
                "timestamp_ns_utc" => {
                    DataType::Datetime(TimeUnit::Nanoseconds, Some(TimeZone::UTC))
                }
                "float64" => DataType::Float64,
                "int64" => DataType::Int64,
                "bool" => DataType::Boolean,
                other => return Err(format!("unsupported empty table Arrow type: {other}")),
            };
            Ok(Series::new_empty(field.name.clone().into(), &data_type).into())
        })
        .collect::<Result<Vec<Column>, String>>()?;
    DataFrame::new(0, columns).map_err(|error| error.to_string())
}

fn string_values(frame: &DataFrame, name: &str) -> Result<Vec<String>, String> {
    let values = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::String)
        .map_err(|error| error.to_string())?;
    values
        .str()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| {
            value
                .map(str::to_string)
                .ok_or_else(|| format!("{name} contains null"))
        })
        .collect()
}

// Keep the cast owner alive while downstream iterators borrow its buffers.
// Casting retains the existing transport conversion contract.
fn reference_string_column(frame: &DataFrame, name: &str) -> Result<Column, String> {
    let column = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::String)
        .map_err(|error| error.to_string())?;
    let values = column.str().map_err(|error| error.to_string())?;
    if values.null_count() != 0 {
        return Err(format!("{name} contains null"));
    }
    Ok(column)
}

fn reference_timestamp_column(frame: &DataFrame, name: &str) -> Result<Column, String> {
    let source = frame.column(name).map_err(|error| error.to_string())?;
    if !matches!(source.dtype(), DataType::Datetime(TimeUnit::Nanoseconds, timezone)
        if TimeZone::eq_none_as_utc(timezone.as_ref(), Some(&TimeZone::UTC)))
    {
        return Err(format!(
            "{name} must use timestamp[ns, UTC] in the sealed v3 table, found {:?}",
            source.dtype()
        ));
    }
    let column = source
        .cast(&DataType::Int64)
        .map_err(|error| error.to_string())?;
    // The old formatter preflighted every row. Preserve its null/range checks,
    // without allocating and then parsing a timestamp string for each value.
    for value in column.i64().map_err(|error| error.to_string())?.iter() {
        let ns = value.ok_or_else(|| format!("{name} contains null"))?;
        if chrono::DateTime::<chrono::Utc>::from_timestamp(
            ns.div_euclid(1_000_000_000),
            ns.rem_euclid(1_000_000_000) as u32,
        )
        .is_none()
        {
            return Err("v3 runtime timestamp is out of range".to_string());
        }
    }
    Ok(column)
}

fn timestamp_strings(frame: &DataFrame, name: &str) -> Result<Vec<String>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    let valid = match column.dtype() {
        DataType::Datetime(TimeUnit::Nanoseconds, timezone) => {
            // The Arrow replay immediately before this read requires UTC.
            // Polars without its timezone feature materializes UTC as `None`,
            // which is explicitly UTC-equivalent in the Polars type contract.
            TimeZone::eq_none_as_utc(timezone.as_ref(), Some(&TimeZone::UTC))
        }
        _ => false,
    };
    if !valid {
        return Err(format!(
            "{name} must use timestamp[ns, UTC] in the sealed v3 table, found {:?}",
            column.dtype()
        ));
    }
    column
        .cast(&DataType::Int64)
        .map_err(|error| error.to_string())?
        .i64()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| {
            value
                .ok_or_else(|| format!("{name} contains null"))
                .and_then(format_timestamp)
        })
        .collect()
}

#[cfg(test)]
fn float_values(frame: &DataFrame, name: &str) -> Result<Vec<f64>, String> {
    frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::Float64)
        .map_err(|error| error.to_string())?
        .f64()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| {
            value
                .filter(|item| item.is_finite())
                .ok_or_else(|| format!("{name} contains invalid value"))
        })
        .collect()
}

fn backed_float_values(frame: &DataFrame, name: &str) -> Result<StoredField, String> {
    let column = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::Float64)
        .map_err(|error| error.to_string())?;
    let values = column.f64().map_err(|error| error.to_string())?;
    let mut history = NumericHistory::filled(values.len(), f64::NAN)?;
    for (index, value) in values.iter().enumerate() {
        history[index] = value
            .filter(|value| value.is_finite())
            .ok_or_else(|| format!("{name} contains invalid value"))?;
    }
    Ok(StoredField::new(history))
}

fn session_windows_from_frame(frame: &DataFrame) -> Result<Vec<MarketDataSessionWindowV2>, String> {
    if frame
        .estimated_size()
        .saturating_add(frame.height().saturating_mul(512))
        > 16 * 1024 * 1024
    {
        return Err(
            "runtime_source_resource_error: session window metadata budget exceeded".into(),
        );
    }
    let labels = string_values(frame, "session_label")?;
    let opens = timestamp_strings(frame, "open_timestamp")?;
    let closes = timestamp_strings(frame, "close_timestamp")?;
    if labels.len() != opens.len() || labels.len() != closes.len() {
        return Err("v3 runtime session table columns have inconsistent lengths".to_string());
    }
    Ok(labels
        .into_iter()
        .zip(opens)
        .zip(closes)
        .map(
            |((session_label, open_timestamp), close_timestamp)| MarketDataSessionWindowV2 {
                session_label,
                open_timestamp,
                close_timestamp,
            },
        )
        .collect())
}

fn stock_margin_runtime_windows(windows: &[MarketDataSessionWindowV2], labels: &[String], finance_start: &str) -> Result<Vec<MarketDataSessionWindowV2>, String> {
    let expected = labels.iter().map(String::as_str).collect::<BTreeSet<_>>();
    if windows.iter().any(|window| !expected.contains(window.session_label.as_str()) && window.session_label.as_str() >= finance_start) {
        return Err("stock margin financial session window differs from execution timeline".into());
    }
    let projected = windows.iter().filter(|window| expected.contains(window.session_label.as_str())).cloned().collect::<Vec<_>>();
    if projected.iter().map(|window| window.session_label.as_str()).collect::<BTreeSet<_>>() != expected {
        return Err("stock margin execution timeline has missing session window".into());
    }
    Ok(projected)
}

fn common_available_runtime_windows(
    windows: &[MarketDataSessionWindowV2],
    labels: &[String],
) -> Result<Vec<MarketDataSessionWindowV2>, String> {
    let Some(first_label) = labels.first().map(String::as_str) else {
        return Err("v3 runtime execution_timeline is empty".into());
    };
    let projected: Vec<MarketDataSessionWindowV2> = windows
        .iter()
        .filter(|window| window.session_label.as_str() >= first_label)
        .cloned()
        .collect();
    if projected.len() != labels.len()
        || !projected
            .iter()
            .map(|window| window.session_label.as_str())
            .eq(labels.iter().map(String::as_str))
    {
        return Ok(windows.to_vec());
    }
    Ok(projected)
}

#[cfg(test)]
mod common_available_runtime_windows_tests {
    use super::*;

    fn sw(label: &str) -> MarketDataSessionWindowV2 {
        MarketDataSessionWindowV2 {
            session_label: label.to_string(),
            open_timestamp: format!("{label}T14:30:00Z"),
            close_timestamp: format!("{label}T21:00:00Z"),
        }
    }

    #[test]
    fn trims_only_leading_pre_inception_sessions_when_coverage_from_first_bar_is_exact() {
        let windows = vec![sw("1993-01-27"), sw("1993-01-28"), sw("1993-01-29"), sw("1993-02-01")];
        let labels = vec!["1993-01-29".to_string(), "1993-02-01".to_string()];
        let projected = common_available_runtime_windows(&windows, &labels).unwrap();
        assert_eq!(
            projected.iter().map(|w| w.session_label.as_str()).collect::<Vec<_>>(),
            vec!["1993-01-29", "1993-02-01"]
        );
    }

    #[test]
    fn preserves_mismatch_on_interior_or_trailing_missing_sessions_to_fail_closed() {
        let windows = vec![sw("1993-01-28"), sw("1993-01-29"), sw("1993-02-01"), sw("1993-02-02")];
        // Interior gap (1993-02-01 missing)
        let interior_gap = vec!["1993-01-29".to_string(), "1993-02-02".to_string()];
        assert_eq!(
            common_available_runtime_windows(&windows, &interior_gap).unwrap().len(),
            windows.len()
        );
        // Trailing gap (1993-02-02 missing)
        let trailing_gap = vec!["1993-01-29".to_string(), "1993-02-01".to_string()];
        assert_eq!(
            common_available_runtime_windows(&windows, &trailing_gap).unwrap().len(),
            windows.len()
        );
    }
}

#[cfg(test)]
fn build_execution_frames(
    source: &DataFrame,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
) -> Result<RuntimeExecutionFrames, String> {
    build_execution_frames_controlled(source, symbols, execution, sessions, None, None, None)
}

fn build_execution_frames_controlled(
    source: &DataFrame,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
    control: Option<RuntimeReplayControl<'_>>,
    spill_storage: Option<&ReplaySpillStorage>,
    sparse_prehistory_before: Option<&str>,
) -> Result<RuntimeExecutionFrames, String> {
    if symbols.len() > 255 {
        return Err(
            "runtime_source_resource_error: execution column metadata budget exceeded".into(),
        );
    }
    let source_symbols = reference_string_column(source, "symbol")?;
    let labels = reference_string_column(source, "session_label")?;
    let events = reference_timestamp_column(source, "event_timestamp")?;
    let available = reference_timestamp_column(source, "available_timestamp")?;
    let opens = execution_float_column(source, "open")?;
    let highs = execution_float_column(source, "high")?;
    let lows = execution_float_column(source, "low")?;
    let closes = execution_float_column(source, "close")?;
    let volumes = execution_float_column(source, "volume")?;
    let lengths = [
        source_symbols.len(),
        labels.len(),
        events.len(),
        available.len(),
        opens.len(),
        highs.len(),
        lows.len(),
        closes.len(),
        volumes.len(),
    ];
    if lengths.iter().any(|length| *length != source.height()) {
        return Err("v3 runtime execution columns have inconsistent lengths".to_string());
    }
    // Index borrowed source keys; prices and timestamps remain immutable.
    let source_labels = labels.str().map_err(|error| error.to_string())?;
    let labels = StringChunks::new(source_labels);
    let event_values = events.i64().map_err(|error| error.to_string())?;
    let available_values = available.i64().map_err(|error| error.to_string())?;
    let events = NumericChunks::new(
        event_values
            .downcast_iter()
            .map(|chunk| chunk.values().as_slice()),
    );
    let available = NumericChunks::new(
        available_values
            .downcast_iter()
            .map(|chunk| chunk.values().as_slice()),
    );
    let ordered_rows = if source.height().saturating_mul(128) > execution_index_heap_budget() {
        disk_execution_order(
            source_symbols.str().map_err(|error| error.to_string())?,
            source_labels,
            event_values,
            symbols,
            execution.row_key_kind == MarketDataIndexKind::SessionLabel,
            control,
            sparse_prehistory_before,
        )?
    } else {
        let mut row_keys = Vec::new();
        let mut seen = HashSet::new();
        let declared_symbols = symbols.iter().map(String::as_str).collect::<HashSet<_>>();
        let mut per_symbol: BTreeMap<&str, HashMap<ExecutionRowKey<'_>, usize>> = BTreeMap::new();
        for (index, ((symbol, label), event)) in source_symbols
            .str()
            .map_err(|error| error.to_string())?
            .iter()
            .flatten()
            .zip(source_labels.iter().flatten())
            .zip(event_values.iter().flatten())
            .enumerate()
        {
            if !declared_symbols.contains(symbol) {
                return Err("v3 runtime execution row has an undeclared symbol".to_string());
            }
            let key = if execution.row_key_kind == MarketDataIndexKind::SessionLabel {
                ExecutionRowKey::Session(label)
            } else {
                ExecutionRowKey::Timestamp(event)
            };
            let slot = per_symbol.entry(symbol).or_default();
            if slot.insert(key, index).is_some() {
                return Err("v3 runtime execution has duplicate symbol/time rows".to_string());
            }
            if seen.insert(key) {
                row_keys.push(key);
            }
        }
        if per_symbol.len() != symbols.len()
            || (sparse_prehistory_before.is_none() && per_symbol.values().any(|rows| rows.len() != row_keys.len()))
        {
            return Err(
                "v3 runtime execution symbols do not share one complete timeline".to_string(),
            );
        }
        // Membership is complete; output order belongs to row_keys, never the sets.
        drop(seen);
        drop(declared_symbols);
        // Resolve keys once, then release the large hash/enum-key scratch before
        // constructing full-history text columns. These positions preserve the
        // original first-seen timeline and arbitrary interleaved source layouts.
        let ordered_rows = per_symbol
            .iter()
            .map(|(&symbol, rows)| {
                let indices = row_keys
                    .iter()
                    .map(|key| {
                        rows.get(key).copied().or_else(|| {
                            let label = key.text().ok()?;
                            (symbols.first().map(String::as_str) != Some(symbol)
                                && sparse_prehistory_before.is_some_and(|start| label.as_ref() < start))
                                .then_some(usize::MAX)
                        }).ok_or_else(|| format!("missing {symbol}/{}", key.text().unwrap_or_default()))
                    })
                    .collect::<Result<Vec<_>, String>>()?;
                Ok((symbol.to_string(), RowHistory::from_slice(&indices)?))
            })
            .collect::<Result<BTreeMap<_, _>, String>>()?;
        drop(per_symbol);
        drop(row_keys);
        ordered_rows
    };
    let first_rows = symbols
        .first()
        .and_then(|symbol| ordered_rows.get(symbol.as_str()))
        .map(RowHistory::as_slice)
        .unwrap_or(&[]);
    let row_count = first_rows.len();
    let session_map: BTreeMap<_, _> = sessions
        .iter()
        .map(|item| (item.session_label.as_str(), item))
        .collect();
    let event_is_open =
        execution.timestamp_semantics.timestamp_convention == BarTimestampConventionV1::BarOpen;
    let available_is_event = first_rows
        .iter()
        .all(|&row| events.at(row) == available.at(row));
    let mut timeline_sink = PreparedFrameSink::new(spill_storage);
    let block_rows = if spill_storage.is_some() {
        65_536
    } else {
        row_count.max(1)
    };
    for block_start in (0..row_count).step_by(block_rows) {
        execution_index_checkpoint(control, block_start)?;
        let block_end = (block_start + block_rows).min(row_count);
        let block_len = block_end - block_start;
        let mut timeline_open = (!event_is_open)
            .then(|| StringChunkedBuilder::new("bar_open_timestamp".into(), block_len));
        let mut timeline_close = event_is_open
            .then(|| StringChunkedBuilder::new("bar_close_timestamp".into(), block_len));
        let mut timeline_available = (!available_is_event)
            .then(|| StringChunkedBuilder::new("available_timestamp".into(), block_len));
        let mut timeline_labels = StringChunkedBuilder::new("session_label".into(), block_len);
        let mut event_text = StringChunkedBuilder::new("event_timestamp".into(), block_len);
        for (position, &first) in first_rows[block_start..block_end].iter().enumerate() {
            let event = events.at(first);
            let available_time = available.at(first);
            let label = labels.at(first);
            for symbol in symbols.iter().skip(1) {
                let peer = ordered_rows
                    .get(symbol.as_str())
                    .and_then(|rows| rows.get(block_start + position))
                    .ok_or_else(|| "v3 runtime execution timeline is incomplete".to_string())?;
                if *peer == usize::MAX { continue; }
                if labels.at(*peer) != label
                    || events.at(*peer) != event
                    || available.at(*peer) != available_time
                {
                    let key = if execution.row_key_kind == MarketDataIndexKind::SessionLabel {
                        label.to_string()
                    } else {
                        format_timestamp(event)?
                    };
                    return Err(format!(
                        "v3 runtime symbol lifecycle mismatch for {symbol}/{key}"
                    ));
                }
            }
            let window = session_map
                .get(label)
                .ok_or_else(|| format!("missing session window {label}"))?;
            let event = format_timestamp(event)?;
            let available_time = format_timestamp(available_time)?;
            // All original bar/session/availability validation still executes before
            // sharing the endpoint mandated by the declared timestamp convention.
            let (open, close) = bar_bounds(&event, &available_time, execution, window)?;
            if let Some(builder) = &mut timeline_open {
                builder.append_value(&open);
            }
            if let Some(builder) = &mut timeline_close {
                builder.append_value(&close);
            }
            if let Some(builder) = &mut timeline_available {
                builder.append_value(&available_time);
            }
            timeline_labels.append_value(label);
            event_text.append_value(&event);
        }
        let renamed = |column: &Column, name: &str| {
            let mut shared = column.clone();
            shared.rename(name.into());
            shared
        };
        let event_column: Column = event_text.finish().into_series().into();
        let label_column: Column = timeline_labels.finish().into_series().into();
        let time_column = renamed(
            if execution.row_key_kind == MarketDataIndexKind::SessionLabel {
                &label_column
            } else {
                &event_column
            },
            "Time",
        );
        let open_column = timeline_open
            .map(|builder| builder.finish().into_series().into())
            .unwrap_or_else(|| renamed(&event_column, "bar_open_timestamp"));
        let close_column = timeline_close
            .map(|builder| builder.finish().into_series().into())
            .unwrap_or_else(|| renamed(&event_column, "bar_close_timestamp"));
        let available_column = timeline_available
            .map(|builder| builder.finish().into_series().into())
            .unwrap_or_else(|| renamed(&event_column, "available_timestamp"));
        let mut timeline = DataFrame::new(
            block_len,
            vec![
                time_column.clone(),
                Series::new(
                    "external_execution_sequence".into(),
                    (block_start as u64..block_end as u64).collect::<Vec<_>>(),
                )
                .into(),
                open_column,
                close_column,
                available_column,
                label_column,
            ],
        )
        .map_err(|error| error.to_string())?;
        if execution.bar_spec.unit == ContractBarUnitV1::Day {
            for symbol in symbols {
                let rows = &ordered_rows[symbol.as_str()][block_start..block_end];
                let clocks: Vec<Option<i64>> = rows.iter().map(|&row| {
                    if row == usize::MAX { None } else { available_values.get(row) }
                }).collect();
                timeline.with_column(Series::new(format!("available_ns:{symbol}").into(), clocks).into())
                    .map_err(|err| err.to_string())?;
            }
        }
        timeline_sink.push(timeline)?;
    }
    let timeline = timeline_sink.finish()?;
    let time_column = timeline
        .column("Time")
        .map_err(|error| error.to_string())?
        .clone();
    let contiguous_spans = ordered_rows
        .iter()
        .filter_map(|(symbol, rows)| {
            let start = *rows.first()?;
            rows.iter()
                .enumerate()
                .all(|(offset, &row)| Some(row) == start.checked_add(offset))
                .then_some((symbol.as_str(), start))
        })
        .collect::<HashMap<_, _>>();
    let mut tables = BTreeMap::new();
    for (name, column) in [
        ("open", &opens),
        ("high", &highs),
        ("low", &lows),
        ("close", &closes),
        ("volume", &volumes),
    ] {
        let values = column.f64().map_err(|error| error.to_string())?;
        let values = NumericChunks::new(
            values
                .downcast_iter()
                .map(|chunk| chunk.values().as_slice()),
        );
        if contiguous_spans.len() == symbols.len() {
            let mut columns = vec![time_column.clone()];
            for symbol in symbols {
                let offset = i64::try_from(contiguous_spans[symbol.as_str()])
                    .map_err(|_| "v3 runtime price slice offset exceeds i64".to_string())?;
                let mut shared = column.slice(offset, row_count);
                shared.rename(symbol.into());
                columns.push(shared);
            }
            tables.insert(
                name,
                DataFrame::new(row_count, columns).map_err(|error| error.to_string())?,
            );
            continue;
        }
        let mut price_sink = PreparedFrameSink::new(spill_storage);
        let price_block_rows = if spill_storage.is_some() {
            16_384
        } else {
            row_count.max(1)
        };
        for start_row in (0..row_count).step_by(price_block_rows) {
            execution_index_checkpoint(control, start_row)?;
            let end_row = (start_row + price_block_rows).min(row_count);
            let length = end_row - start_row;
            let mut columns: Vec<Column> = Vec::with_capacity(symbols.len());
            for symbol in symbols {
                if let Some(&start) = contiguous_spans.get(symbol.as_str()) {
                    let offset = i64::try_from(start + start_row)
                        .map_err(|_| "v3 runtime price slice offset exceeds i64".to_string())?;
                    let mut shared = column.slice(offset, length);
                    shared.rename(symbol.into());
                    columns.push(shared);
                    continue;
                }
                let rows = ordered_rows
                    .get(symbol.as_str())
                    .ok_or_else(|| format!("missing symbol {symbol}"))?;
                let values_for_symbol = rows[start_row..end_row]
                    .iter()
                    .map(|&index| if index == usize::MAX { f64::NAN } else { values.at(index) })
                    .collect::<Vec<_>>();
                columns.push(Series::new(symbol.into(), values_for_symbol).into());
            }
            price_sink.push(DataFrame::new(length, columns).map_err(|error| error.to_string())?)?;
        }
        let frame = price_sink.finish()?;
        let mut columns = vec![time_column.clone()];
        columns.extend(frame.columns().iter().cloned());
        tables.insert(
            name,
            DataFrame::new(row_count, columns).map_err(|error| error.to_string())?,
        );
    }

    Ok((row_count, timeline, tables))
}

#[derive(Clone)]
struct ExecutionCoverageSourceColumns {
    row_ids: Column,
    events: Column,
    available: Column,
}

#[derive(Default)]
struct ExecutionCoverageFacts {
    source_rows: RowHistory,
    session_indices: RowHistory,
    sessions: Vec<(String, Option<String>)>,
    source_columns: Option<ExecutionCoverageSourceColumns>,
}

impl ExecutionCoverageFacts {
    fn len(&self) -> usize {
        self.source_rows.len()
    }
    fn is_empty(&self) -> bool {
        self.source_rows.is_empty()
    }
    fn materialize(&self) -> Result<Vec<CoverageDecisionFactV1>, String> {
        if self.source_rows.len() != self.session_indices.len() {
            return Err("v3 runtime execution coverage indices are inconsistent".into());
        }
        if self.source_rows.is_empty() {
            return Ok(Vec::new());
        }
        let source = self.source_columns.as_ref().ok_or_else(|| {
            "v3 runtime execution coverage source columns are missing".to_string()
        })?;
        let ids = source.row_ids.str().map_err(|error| error.to_string())?;
        let events = source
            .events
            .cast(&DataType::Int64)
            .map_err(|error| error.to_string())?;
        let available = source
            .available
            .cast(&DataType::Int64)
            .map_err(|error| error.to_string())?;
        let events = events.i64().map_err(|error| error.to_string())?;
        let available = available.i64().map_err(|error| error.to_string())?;
        self.source_rows
            .iter()
            .zip(&self.session_indices)
            .map(|(&row, &session_index)| {
                let (session_label, destination_open_timestamp) =
                    self.sessions.get(session_index).ok_or_else(|| {
                        "v3 runtime execution coverage session index is invalid".to_string()
                    })?;
                let id = ids
                    .get(row)
                    .ok_or_else(|| "source_row_id contains null".to_string())?;
                let event = events
                    .get(row)
                    .ok_or_else(|| "event_timestamp contains null".to_string())?;
                let available = available
                    .get(row)
                    .ok_or_else(|| "available_timestamp contains null".to_string())?;
                Ok(CoverageDecisionFactV1 {
                    session_label: session_label.clone(),
                    decision_cutoff_timestamp: None,
                    destination_open_timestamp: destination_open_timestamp.clone(),
                    projection_status: "usable".to_string(),
                    reason: None,
                    selected_source_row_id: Some(id.to_string()),
                    selected_event_timestamp: Some(format_timestamp(event)?),
                    selected_available_timestamp: Some(format_timestamp(available)?),
                    declared_max_age: None,
                    observed_age_seconds: None,
                    expectation_status: "unknown".to_string(),
                })
            })
            .collect()
    }
    #[cfg(test)]
    fn resident_row_metadata_bytes(&self) -> usize {
        (self.source_rows.heap_capacity() + self.session_indices.heap_capacity())
            * std::mem::size_of::<usize>()
            + self.sessions.capacity() * std::mem::size_of::<(String, Option<String>)>()
            + self
                .sessions
                .iter()
                .map(|(label, open)| label.capacity() + open.as_ref().map_or(0, String::capacity))
                .sum::<usize>()
    }
}

#[cfg(test)]
fn build_execution_coverage_facts(
    source: &DataFrame,
    timeline: &DataFrame,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
) -> Result<ExecutionCoverageFacts, String> {
    // Validate every column before filtering symbols. Retain Arrow owners while
    // borrowing strings and native clocks instead of full-history text scratch.
    build_execution_coverage_facts_controlled(source, timeline, symbols, execution, sessions, None)
}

fn build_execution_coverage_facts_controlled(
    source: &DataFrame,
    timeline: &DataFrame,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
    control: Option<RuntimeReplayControl<'_>>,
) -> Result<ExecutionCoverageFacts, String> {
    // Validate every column before filtering symbols. Retain Arrow owners while
    // borrowing strings and native clocks instead of full-history text scratch.
    let source_symbols = reference_string_column(source, "symbol")?;
    let source_labels = reference_string_column(source, "session_label")?;
    let source_events = reference_timestamp_column(source, "event_timestamp")?;
    let _available = reference_timestamp_column(source, "available_timestamp")?;
    let source_row_ids = reference_string_column(source, "source_row_id")?;
    let keys = reference_string_column(timeline, "Time")?;
    let timeline_labels = reference_string_column(timeline, "session_label")?;
    if keys.len() != timeline_labels.len() || symbols.is_empty() {
        return Err("v3 runtime execution coverage grid is inconsistent".to_string());
    }
    let first_symbol = symbols[0].as_str();
    let session_key = execution.row_key_kind == MarketDataIndexKind::SessionLabel;
    let mut rows_by_key = HashMap::new();
    let disk_rows = (source.height().saturating_mul(64) > execution_index_heap_budget())
        .then(DiskExecutionIndex::new)
        .transpose()?;
    for (index, ((symbol, label), event)) in source_symbols
        .str()
        .map_err(|error| error.to_string())?
        .iter()
        .zip(
            source_labels
                .str()
                .map_err(|error| error.to_string())?
                .iter(),
        )
        .zip(
            source_events
                .i64()
                .map_err(|error| error.to_string())?
                .iter(),
        )
        .enumerate()
    {
        if index % 4096 == 0 {
            execution_index_checkpoint(control, index)?;
        }
        if symbol != Some(first_symbol) {
            continue;
        }
        let key = if session_key {
            ExecutionRowKey::Session(label.expect("validated session_label"))
        } else {
            ExecutionRowKey::Timestamp(event.expect("validated event_timestamp"))
        };
        // Same last-source-row selection as the old lookup; map iteration order
        // never controls output, which follows the timeline below.
        if let Some(disk) = &disk_rows {
            let event_bytes;
            let key_bytes = match key {
                ExecutionRowKey::Session(label) => label.as_bytes(),
                ExecutionRowKey::Timestamp(event) => {
                    event_bytes = event.to_be_bytes();
                    &event_bytes
                }
            };
            disk.replace_position(first_symbol, key_bytes, index)?;
        } else {
            rows_by_key.insert(key, index);
        }
    }
    let session_opens = sessions
        .iter()
        .map(|session| {
            (
                session.session_label.as_str(),
                session.open_timestamp.as_str(),
            )
        })
        .collect::<HashMap<_, _>>();
    let mut facts = ExecutionCoverageFacts {
        source_rows: RowHistory::filled(keys.len(), 0)?,
        session_indices: RowHistory::filled(keys.len(), 0)?,
        sessions: Vec::new(),
        source_columns: Some(ExecutionCoverageSourceColumns {
            row_ids: source_row_ids,
            events: source
                .column("event_timestamp")
                .map_err(|error| error.to_string())?
                .clone(),
            available: source
                .column("available_timestamp")
                .map_err(|error| error.to_string())?
                .clone(),
        }),
    };
    let mut session_indices = HashMap::new();
    for (position, (key, session_label)) in keys
        .str()
        .map_err(|error| error.to_string())?
        .iter()
        .zip(
            timeline_labels
                .str()
                .map_err(|error| error.to_string())?
                .iter(),
        )
        .enumerate()
    {
        if position % 4096 == 0 {
            execution_index_checkpoint(control, position)?;
        }
        let key = key.expect("validated Time");
        let session_label = session_label.expect("validated session_label");
        let row_key = if session_key {
            Some(ExecutionRowKey::Session(key))
        } else {
            // Preserve exact rendered-key identity. Equivalent but differently
            // spelled clocks were missing keys in the original string lookup.
            parse_utc_nanos(key)
                .ok()
                .filter(|ns| format_timestamp(*ns).is_ok_and(|rendered| rendered == key))
                .map(ExecutionRowKey::Timestamp)
        };
        let index = if let (Some(disk), Some(row_key)) = (&disk_rows, row_key.as_ref()) {
            let event_bytes;
            let key_bytes = match row_key {
                ExecutionRowKey::Session(label) => label.as_bytes(),
                ExecutionRowKey::Timestamp(event) => {
                    event_bytes = event.to_be_bytes();
                    &event_bytes
                }
            };
            disk.get(first_symbol, key_bytes)?
        } else {
            row_key
                .as_ref()
                .and_then(|key| rows_by_key.get(key))
                .copied()
        }
        .ok_or_else(|| format!("v3 runtime execution coverage row is missing: {key}"))?;
        let session_index = if let Some(&index) = session_indices.get(session_label) {
            index
        } else {
            let index = facts.sessions.len();
            let open = session_opens
                .get(session_label)
                .map(|value| (*value).to_string());
            facts.sessions.push((session_label.to_string(), open));
            session_indices.insert(session_label, index);
            index
        };
        facts.source_rows[position] = index;
        facts.session_indices[position] = session_index;
    }
    Ok(facts)
}

fn observed_age_seconds(destination_open: &str, selected_available: &str) -> Option<i64> {
    let destination_open_ns = parse_utc_nanos(destination_open).ok()?;
    let selected_available_ns = parse_utc_nanos(selected_available).ok()?;
    destination_open_ns
        .checked_sub(selected_available_ns)
        .map(|delta_ns| delta_ns / 1_000_000_000)
}

type ReferenceSourceKey<'data> = (&'data str, &'data str);

fn reference_source_key<'data>(
    feature_id: &'data str,
    source_row_id: &'data str,
) -> ReferenceSourceKey<'data> {
    (feature_id, source_row_id)
}

#[derive(Clone)]
struct ReferenceEvidence<'data> {
    source_index: usize,
    source_session_label: &'data str,
    event_ns: i64,
    available_ns: i64,
}

fn reference_evidence_from_columns<'data>(
    index: usize,
    session: &'data str,
    event_ns: i64,
    available_ns: i64,
) -> ReferenceEvidence<'data> {
    ReferenceEvidence {
        source_index: index,
        source_session_label: session,
        event_ns,
        available_ns,
    }
}

struct ReferenceRowIndex<'data> {
    #[cfg(test)]
    lifetime_probe: std::sync::Arc<()>,
    feature_id: &'data str,
    positions: HashMap<&'data str, usize>,
    disk_positions: Option<DiskSourcePositions>,
    source_ids: &'data StringChunked,
    sessions: &'data StringChunked,
    events: &'data Int64Chunked,
    available: &'data Int64Chunked,
}

impl<'data> ReferenceRowIndex<'data> {
    fn new(
        feature_id: &'data str,
        source_ids: &'data StringChunked,
        sessions: &'data StringChunked,
        events: &'data Int64Chunked,
        available: &'data Int64Chunked,
    ) -> Result<Self, String> {
        Self::new_with_position_budget(
            feature_id,
            source_ids,
            sessions,
            events,
            available,
            reference_position_heap_budget(),
        )
    }

    fn new_with_position_budget(
        feature_id: &'data str,
        source_ids: &'data StringChunked,
        sessions: &'data StringChunked,
        events: &'data Int64Chunked,
        available: &'data Int64Chunked,
        budget: usize,
    ) -> Result<Self, String> {
        if [sessions.len(), events.len(), available.len()]
            .iter()
            .any(|length| *length != source_ids.len())
        {
            return Err("v3 runtime reference columns have inconsistent lengths".into());
        }
        if source_ids.null_count() != 0
            || sessions.null_count() != 0
            || events.null_count() != 0
            || available.null_count() != 0
        {
            return Err("v3 runtime reference contains null typed columns".into());
        }
        // Conservative entry estimate includes hash-table spare buckets. Long
        // IDs remain borrowed in memory and are stored only on disk otherwise.
        let use_disk = source_ids
            .len()
            .checked_mul(64)
            .is_none_or(|bytes| bytes > budget);
        let disk_positions = if use_disk {
            Some(DiskSourcePositions::new()?)
        } else {
            None
        };
        Ok(Self {
            feature_id,
            positions: HashMap::with_capacity(if use_disk { 0 } else { source_ids.len() }),
            disk_positions,
            source_ids,
            sessions,
            events,
            available,
            #[cfg(test)]
            lifetime_probe: std::sync::Arc::new(()),
        })
    }

    fn insert_position(&mut self, id: &'data str, index: usize) -> Result<bool, String> {
        if let Some(disk) = &self.disk_positions {
            let evidence = self
                .evidence(index)
                .ok_or("reference index position is invalid")?;
            disk.insert(
                id,
                index,
                evidence.source_session_label,
                evidence.event_ns,
                evidence.available_ns,
            )
        } else {
            Ok(self.positions.insert(id, index).is_some())
        }
    }

    fn finish_positions(&self) -> Result<(), String> {
        if let Some(disk) = &self.disk_positions {
            disk.finish()?;
        }
        Ok(())
    }

    fn select_disk_session(
        &self,
        session: &str,
        cutoff: Option<i64>,
    ) -> Result<Option<(ReferenceSourceKey<'data>, ReferenceEvidence<'data>, bool)>, String> {
        let disk = self
            .disk_positions
            .as_ref()
            .ok_or("reference disk index is missing")?;
        disk.select_session(session, cutoff)?
            .map(|(index, eligible)| {
                Ok((
                    self.key(index)
                        .ok_or("reference disk source key is missing")?,
                    self.evidence(index)
                        .ok_or("reference disk evidence is missing")?,
                    eligible,
                ))
            })
            .transpose()
    }

    fn select_disk_asof(
        &self,
        cutoff: i64,
    ) -> Result<Option<IndexedReferenceEvidence<'data>>, String> {
        let disk = self
            .disk_positions
            .as_ref()
            .ok_or("reference disk index is missing")?;
        disk.select_asof(cutoff)?
            .map(|index| {
                let evidence = self
                    .evidence(index)
                    .ok_or("reference disk evidence is missing")?;
                Ok(IndexedReferenceEvidence {
                    source_id: self
                        .source_ids
                        .get(index)
                        .ok_or("reference disk source ID is missing")?,
                    source_index: index,
                    event_ns: evidence.event_ns,
                    available_ns: evidence.available_ns,
                })
            })
            .transpose()
    }

    fn position(&self, key: &ReferenceSourceKey<'_>) -> Result<Option<usize>, String> {
        if key.0 != self.feature_id {
            return Ok(None);
        }
        if let Some(disk) = &self.disk_positions {
            disk.get(key.1)
        } else {
            Ok(self.positions.get(key.1).copied())
        }
    }

    fn evidence(&self, index: usize) -> Option<ReferenceEvidence<'data>> {
        Some(reference_evidence_from_columns(
            index,
            self.sessions.get(index)?,
            self.events.get(index)?,
            self.available.get(index)?,
        ))
    }

    fn key(&self, index: usize) -> Option<ReferenceSourceKey<'data>> {
        Some((self.feature_id, self.source_ids.get(index)?))
    }

    fn get(
        &self,
        key: &ReferenceSourceKey<'_>,
    ) -> Result<Option<ReferenceEvidence<'data>>, String> {
        Ok(self.position(key)?.and_then(|index| self.evidence(index)))
    }

    #[cfg(test)]
    fn iter(&self) -> impl Iterator<Item = (&&'data str, &usize)> {
        self.positions.iter()
    }
}

#[derive(Clone, Debug)]
struct IndexedReferenceEvidence<'data> {
    source_id: &'data str,
    source_index: usize,
    event_ns: i64,
    available_ns: i64,
}

#[derive(Clone)]
struct DestinationSessionIndex {
    rows_by_session: HashMap<String, Arc<RowHistory>>,
    indexed_row_count: usize,
}

trait ProjectionOperationObserver {
    fn raw_index_checkpoint(&mut self, _rows: usize) -> Result<(), String> {
        Ok(())
    }
    #[cfg(test)]
    fn raw_index_created(&mut self, _lifetime: std::sync::Weak<()>) {}
    #[cfg(test)]
    fn projection_output_allocating(&mut self) {}
    fn destination_index_built(&mut self) {}
    fn destination_row_indexed(&mut self) {}
    fn mapping_row_read(&mut self) {}
    fn mapping_row_consumed(&mut self) {}
    fn raw_row_read(&mut self) {}
    fn raw_candidate_considered(&mut self) {}
    fn destination_bucket_lookup(&mut self) {}
    fn destination_row_touched(&mut self) {}
}

struct ControlledProjectionOperationObserver<'a> {
    control: Option<RuntimeReplayControl<'a>>,
}

impl ProjectionOperationObserver for ControlledProjectionOperationObserver<'_> {
    fn raw_index_checkpoint(&mut self, rows: usize) -> Result<(), String> {
        if let Some(control) = self.control {
            if (control.canceled)() {
                return Err("runtime_source_preparation_canceled".into());
            }
            (control.phase_progress)("reference_index_rows", &rows.to_string());
            if (control.canceled)() {
                return Err("runtime_source_preparation_canceled".into());
            }
        }
        Ok(())
    }
    fn destination_index_built(&mut self) {}
    fn destination_row_indexed(&mut self) {}
    fn mapping_row_read(&mut self) {}
    fn mapping_row_consumed(&mut self) {}
    fn raw_row_read(&mut self) {}
    fn raw_candidate_considered(&mut self) {}
    fn destination_bucket_lookup(&mut self) {}
    fn destination_row_touched(&mut self) {}
}

struct NoopProjectionOperationObserver;

impl ProjectionOperationObserver for NoopProjectionOperationObserver {}

#[cfg(test)]
#[derive(Default)]
struct ProjectionOperationCounts {
    destination_index_builds: usize,
    destination_rows_indexed: usize,
    mapping_rows_read: usize,
    mapping_rows_consumed: usize,
    raw_rows_read: usize,
    raw_candidates_considered: usize,
    destination_bucket_lookups: usize,
    destination_rows_touched: usize,
}

#[cfg(test)]
impl ProjectionOperationObserver for ProjectionOperationCounts {
    fn destination_index_built(&mut self) {
        self.destination_index_builds += 1;
    }
    fn destination_row_indexed(&mut self) {
        self.destination_rows_indexed += 1;
    }
    fn mapping_row_read(&mut self) {
        self.mapping_rows_read += 1;
    }
    fn mapping_row_consumed(&mut self) {
        self.mapping_rows_consumed += 1;
    }
    fn raw_row_read(&mut self) {
        self.raw_rows_read += 1;
    }
    fn raw_candidate_considered(&mut self) {
        self.raw_candidates_considered += 1;
    }
    fn destination_bucket_lookup(&mut self) {
        self.destination_bucket_lookups += 1;
    }
    fn destination_row_touched(&mut self) {
        self.destination_rows_touched += 1;
    }
}

fn index_destination_sessions_with_observer<O: ProjectionOperationObserver>(
    session_labels: &StringChunked,
    observer: &mut O,
) -> Result<DestinationSessionIndex, String> {
    observer.destination_index_built();
    if session_labels.null_count() != 0 {
        return Err("session_label contains null".into());
    }
    let mut counts = HashMap::<String, usize>::new();
    let mut metadata_bytes = 0usize;
    for label in session_labels.iter().flatten() {
        if !counts.contains_key(label) {
            metadata_bytes = metadata_bytes
                .checked_add(label.len().saturating_add(256))
                .ok_or("runtime_source_resource_error: session metadata overflow")?;
            if metadata_bytes > 16 * 1024 * 1024 {
                return Err(
                    "runtime_source_resource_error: session metadata budget exceeded".into(),
                );
            }
            counts.insert(label.to_string(), 0);
        }
        *counts.get_mut(label).unwrap() += 1;
    }
    let mut rows_by_session = counts
        .iter()
        .map(|(label, &count)| {
            RowHistory::filled(count, 0).map(|rows| (label.clone(), Arc::new(rows)))
        })
        .collect::<Result<HashMap<_, _>, _>>()?;
    counts.values_mut().for_each(|count| *count = 0);
    for (row, label) in session_labels.iter().flatten().enumerate() {
        observer.destination_row_indexed();
        let offset = counts.get_mut(label).unwrap();
        Arc::get_mut(rows_by_session.get_mut(label).unwrap()).unwrap()[*offset] = row;
        *offset += 1;
    }
    Ok(DestinationSessionIndex {
        rows_by_session,
        indexed_row_count: session_labels.len(),
    })
}

fn reference_is_preferred(
    candidate_id: &str,
    candidate: &ReferenceEvidence<'_>,
    current_id: &str,
    current: &ReferenceEvidence<'_>,
) -> bool {
    candidate.available_ns > current.available_ns
        || (candidate.available_ns == current.available_ns
            && (candidate.event_ns > current.event_ns
                || (candidate.event_ns == current.event_ns && candidate_id < current_id)))
}

fn build_reference_session_index<'data>(
    raw_rows: &ReferenceRowIndex<'data>,
) -> HashMap<&'data str, Vec<usize>> {
    let mut sessions: HashMap<&str, Vec<usize>> = HashMap::new();
    // Sequential source-column traversal needs no per-row hash lookup or strings.
    for (index, session) in raw_rows.sessions.iter().flatten().enumerate() {
        sessions.entry(session).or_default().push(index);
    }
    sessions
}

fn select_reference_evidence_with_observer<'data, O: ProjectionOperationObserver>(
    indices: impl IntoIterator<Item = usize>,
    raw_rows: &ReferenceRowIndex<'data>,
    cutoff_ns: Option<i64>,
    observer: &mut O,
) -> Result<(ReferenceSourceKey<'data>, ReferenceEvidence<'data>, bool), String> {
    let mut newest: Option<(ReferenceSourceKey<'_>, ReferenceEvidence<'_>)> = None;
    let mut newest_eligible: Option<(ReferenceSourceKey<'_>, ReferenceEvidence<'_>)> = None;
    for index in indices {
        observer.raw_candidate_considered();
        let key = raw_rows
            .key(index)
            .ok_or_else(|| "v3 runtime reference session index is inconsistent".to_string())?;
        let row = raw_rows
            .evidence(index)
            .ok_or_else(|| "v3 runtime reference session index is inconsistent".to_string())?;
        if newest.as_ref().is_none_or(|(current_key, current)| {
            reference_is_preferred(key.1, &row, current_key.1, current)
        }) {
            newest = Some((key, row.clone()));
        }
        if cutoff_ns.is_some_and(|cutoff| row.available_ns <= cutoff)
            && newest_eligible
                .as_ref()
                .is_none_or(|(current_key, current)| {
                    reference_is_preferred(key.1, &row, current_key.1, current)
                })
        {
            newest_eligible = Some((key, row));
        }
    }
    if let Some((key, row)) = newest_eligible {
        return Ok((key, row, true));
    }
    newest
        .map(|(key, row)| (key, row, false))
        .ok_or_else(|| "v3 runtime reference session has no raw rows".to_string())
}

#[cfg(test)]
fn select_reference_evidence<'data>(
    keys: &[ReferenceSourceKey<'_>],
    raw_rows: &ReferenceRowIndex<'data>,
    cutoff_ns: Option<i64>,
) -> Result<(ReferenceSourceKey<'data>, ReferenceEvidence<'data>, bool), String> {
    let mut observer = NoopProjectionOperationObserver;
    let indices = keys
        .iter()
        .map(|key| {
            raw_rows
                .position(key)?
                .ok_or_else(|| "v3 runtime reference session index is inconsistent".to_string())
        })
        .collect::<Result<Vec<_>, _>>()?;
    select_reference_evidence_with_observer(indices, raw_rows, cutoff_ns, &mut observer)
}

fn optional_string_values(frame: &DataFrame, name: &str) -> Result<Vec<Option<String>>, String> {
    let values = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::String)
        .map_err(|error| error.to_string())?;
    Ok(values
        .str()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| value.map(str::to_string))
        .collect())
}

fn bool_values(frame: &DataFrame, name: &str) -> Result<Vec<bool>, String> {
    frame
        .column(name)
        .map_err(|error| error.to_string())?
        .bool()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| value.ok_or_else(|| format!("{name} contains null")))
        .collect()
}

fn optional_timestamp_strings(
    frame: &DataFrame,
    name: &str,
) -> Result<Vec<Option<String>>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    let valid = matches!(
        column.dtype(),
        DataType::Datetime(TimeUnit::Nanoseconds, timezone)
            if TimeZone::eq_none_as_utc(timezone.as_ref(), Some(&TimeZone::UTC))
    );
    if !valid {
        return Err(format!(
            "{name} must use timestamp[ns, UTC] in the sealed v3 table, found {:?}",
            column.dtype()
        ));
    }
    column
        .cast(&DataType::Int64)
        .map_err(|error| error.to_string())?
        .i64()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| value.map(format_timestamp).transpose())
        .collect()
}

fn optional_coverage_timestamp_strings(
    frame: &DataFrame,
    name: &str,
) -> Result<Vec<Option<String>>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    if matches!(
        column.dtype(),
        DataType::Datetime(TimeUnit::Nanoseconds, timezone)
            if TimeZone::eq_none_as_utc(timezone.as_ref(), Some(&TimeZone::UTC))
    ) {
        return optional_timestamp_strings(frame, name);
    }
    if matches!(column.dtype(), DataType::String) {
        return optional_string_values(frame, name);
    }
    Err(format!(
        "{name} must use timestamp[ns, UTC] or string in the projected sealed view, found {:?}",
        column.dtype()
    ))
}

#[derive(Clone)]
struct EligibilityMappingEvidence {
    source_row_id: String,
    source_session_label: String,
    destination_session_label: Option<String>,
    order_cutoff_timestamp: Option<String>,
    destination_open_timestamp: Option<String>,
    selected_event_timestamp: String,
    selected_available_timestamp: String,
    eligible: bool,
    reason: String,
}

#[derive(Clone)]
struct ReferenceProjectionContext {
    spill_storage: Option<Arc<ReplaySpillStorage>>,
    execution_times: Column,
    first_execution_session: Option<String>,
    destination_row_indices: DestinationSessionIndex,
    sessions: HashMap<String, MarketDataSessionWindowV2>,
    source_sessions: HashMap<String, Vec<String>>,
    mappings_by_feature: HashMap<String, Vec<EligibilityMappingEvidence>>,
}

fn build_reference_projection_context_with_observer<O: ProjectionOperationObserver>(
    eligibility_mapping: &DataFrame,
    execution_timeline: &DataFrame,
    session_windows: &[MarketDataSessionWindowV2],
    observer: &mut O,
) -> Result<ReferenceProjectionContext, String> {
    if eligibility_mapping
        .estimated_size()
        .saturating_add(eligibility_mapping.height().saturating_mul(512))
        > 64 * 1024 * 1024
    {
        return Err("runtime_source_resource_error: eligibility metadata budget exceeded".into());
    }
    let execution_times = execution_timeline
        .column("Time")
        .map_err(|error| error.to_string())?
        .cast(&DataType::String)
        .map_err(|error| error.to_string())?;
    let execution_session_column = execution_timeline
        .column("session_label")
        .map_err(|error| error.to_string())?;
    let execution_sessions = execution_session_column
        .str()
        .map_err(|error| error.to_string())?;
    if execution_times.len() != execution_sessions.len() {
        return Err("v3 runtime execution timeline columns have inconsistent lengths".to_string());
    }
    let destination_row_indices =
        index_destination_sessions_with_observer(execution_sessions, observer)?;
    if destination_row_indices.indexed_row_count != execution_times.len() {
        return Err("v3 runtime destination session index is incomplete".to_string());
    }

    let mut sessions = HashMap::new();
    for window in session_windows {
        if sessions
            .insert(window.session_label.clone(), window.clone())
            .is_some()
        {
            return Err("v3 runtime contains duplicate destination session windows".to_string());
        }
    }

    let feature_ids = string_values(eligibility_mapping, "feature_id")?;
    let source_row_ids = string_values(eligibility_mapping, "source_row_id")?;
    let source_sessions = string_values(eligibility_mapping, "source_session_label")?;
    let destination_sessions =
        optional_string_values(eligibility_mapping, "destination_session_label")?;
    let order_cutoffs = optional_timestamp_strings(eligibility_mapping, "order_cutoff_timestamp")?;
    let destination_opens =
        optional_timestamp_strings(eligibility_mapping, "destination_open_timestamp")?;
    let selected_events = timestamp_strings(eligibility_mapping, "selected_event_timestamp")?;
    let selected_available =
        timestamp_strings(eligibility_mapping, "selected_available_timestamp")?;
    let eligible = bool_values(eligibility_mapping, "eligible")?;
    let reasons = string_values(eligibility_mapping, "reason")?;
    let lengths = [
        feature_ids.len(),
        source_row_ids.len(),
        source_sessions.len(),
        destination_sessions.len(),
        order_cutoffs.len(),
        destination_opens.len(),
        selected_events.len(),
        selected_available.len(),
        eligible.len(),
        reasons.len(),
    ];
    if lengths
        .iter()
        .any(|length| *length != eligibility_mapping.height())
    {
        return Err("v3 runtime eligibility columns have inconsistent lengths".to_string());
    }

    let mut mappings_by_feature: HashMap<String, Vec<EligibilityMappingEvidence>> = HashMap::new();
    for index in 0..eligibility_mapping.height() {
        observer.mapping_row_read();
        mappings_by_feature
            .entry(feature_ids[index].clone())
            .or_default()
            .push(EligibilityMappingEvidence {
                source_row_id: source_row_ids[index].clone(),
                source_session_label: source_sessions[index].clone(),
                destination_session_label: destination_sessions[index].clone(),
                order_cutoff_timestamp: order_cutoffs[index].clone(),
                destination_open_timestamp: destination_opens[index].clone(),
                selected_event_timestamp: selected_events[index].clone(),
                selected_available_timestamp: selected_available[index].clone(),
                eligible: eligible[index],
                reason: reasons[index].clone(),
            });
    }

    Ok(ReferenceProjectionContext {
        spill_storage: (execution_times.len() > 65_536)
            .then(|| ReplaySpillStorage::new().map(Arc::new))
            .transpose()?,
        execution_times,
        first_execution_session: execution_sessions
            .iter()
            .flatten()
            .min()
            .map(str::to_string),
        destination_row_indices,
        sessions,
        source_sessions: HashMap::new(),
        mappings_by_feature,
    })
}

fn build_reference_projection_context(
    eligibility_mapping: &DataFrame,
    execution_timeline: &DataFrame,
    session_windows: &[MarketDataSessionWindowV2],
) -> Result<ReferenceProjectionContext, String> {
    let mut observer = NoopProjectionOperationObserver;
    build_reference_projection_context_with_observer(
        eligibility_mapping,
        execution_timeline,
        session_windows,
        &mut observer,
    )
}

fn validated_destination_label(
    source_session_label: &str,
    destination_session_label: Option<&str>,
    destination_open_timestamp: Option<&str>,
    order_cutoff_timestamp: Option<&str>,
    sessions: &HashMap<String, MarketDataSessionWindowV2>,
) -> Result<String, String> {
    let destination = destination_session_label
        .ok_or_else(|| "eligible reference mapping lacks destination session".to_string())?;
    if destination != source_session_label {
        return Err("reference destination session does not match source session".to_string());
    }
    let window = sessions
        .get(destination)
        .ok_or_else(|| format!("reference destination session is missing: {destination}"))?;
    let declared_open = destination_open_timestamp
        .ok_or_else(|| "eligible reference mapping lacks destination open".to_string())?;
    if declared_open != window.open_timestamp {
        return Err("reference destination open does not match sealed session".to_string());
    }
    let open_ns = parse_utc_nanos(declared_open).map_err(|error| error.to_string())?;
    let expected_cutoff = open_ns
        .checked_sub(1_000_000_000)
        .ok_or_else(|| "reference destination cutoff underflow".to_string())?;
    let declared_cutoff = order_cutoff_timestamp
        .ok_or_else(|| "eligible reference mapping lacks order cutoff".to_string())?;
    if parse_utc_nanos(declared_cutoff).map_err(|error| error.to_string())? != expected_cutoff {
        return Err("reference order cutoff does not match destination open".to_string());
    }
    Ok(destination.to_string())
}

fn validated_asof_destination_label(
    destination_session_label: Option<&str>,
    destination_open_timestamp: Option<&str>,
    order_cutoff_timestamp: Option<&str>,
    sessions: &HashMap<String, MarketDataSessionWindowV2>,
) -> Result<String, String> {
    let destination = destination_session_label
        .ok_or_else(|| "as-of reference mapping lacks destination session".to_string())?;
    let window = sessions
        .get(destination)
        .ok_or_else(|| format!("as-of reference destination session is missing: {destination}"))?;
    let declared_open = destination_open_timestamp
        .ok_or_else(|| "as-of reference mapping lacks destination open".to_string())?;
    if declared_open != window.open_timestamp {
        return Err("as-of reference destination open does not match sealed session".to_string());
    }
    let open_ns = parse_utc_nanos(declared_open).map_err(|error| error.to_string())?;
    let expected_cutoff = open_ns
        .checked_sub(1_000_000_000)
        .ok_or_else(|| "as-of reference destination cutoff underflow".to_string())?;
    let declared_cutoff = order_cutoff_timestamp
        .ok_or_else(|| "as-of reference mapping lacks order cutoff".to_string())?;
    if parse_utc_nanos(declared_cutoff).map_err(|error| error.to_string())? != expected_cutoff {
        return Err("as-of reference order cutoff does not match destination open".to_string());
    }
    Ok(destination.to_string())
}

#[cfg(test)]
fn source_domain_computation_values<'data>(
    source_values: &'data [f64],
    available_timestamps: &Int64Chunked,
    context: &ReferenceProjectionContext,
    seed_context: Option<&EvaluationSeedContext>,
) -> Result<Cow<'data, [f64]>, String> {
    let Some(seed_context) = seed_context else {
        return Ok(Cow::Borrowed(source_values));
    };
    if seed_context.mode != EvaluationStartModeV1::ColdStart {
        return Ok(Cow::Borrowed(source_values));
    }
    let session = context
        .sessions
        .get(&seed_context.scoring_start)
        .ok_or_else(|| {
            format!(
                "evaluation_policy_missing_authoritative_execution_open: {}",
                seed_context.scoring_start
            )
        })?;
    let horizon_ns = parse_utc_nanos(&session.open_timestamp).map_err(|error| {
        format!("evaluation_policy_invalid_authoritative_execution_open: {error}")
    })?;
    if source_values.len() != available_timestamps.len() {
        return Err("v3 runtime source-domain availability length mismatch".to_string());
    }
    source_values
        .iter()
        .zip(available_timestamps.iter())
        .map(|(value, available)| {
            let available_ns = available.ok_or_else(||
                "evaluation_policy_invalid_source_availability: available timestamp contains null".to_string())?;
            Ok(if available_ns < horizon_ns {
                f64::NAN
            } else {
                *value
            })
        })
        .collect::<Result<Vec<_>, String>>()
        .map(Cow::Owned)
}

fn backed_source_domain_values(
    source_values: &StoredField,
    available_timestamps: &Int64Chunked,
    context: &ReferenceProjectionContext,
    seed_context: Option<&EvaluationSeedContext>,
) -> Result<StoredField, String> {
    let Some(seed_context) =
        seed_context.filter(|seed| seed.mode == EvaluationStartModeV1::ColdStart)
    else {
        return Ok(source_values.clone());
    };
    let session = context
        .sessions
        .get(&seed_context.scoring_start)
        .ok_or_else(|| {
            format!(
                "evaluation_policy_missing_authoritative_execution_open: {}",
                seed_context.scoring_start
            )
        })?;
    let horizon_ns = parse_utc_nanos(&session.open_timestamp).map_err(|error| {
        format!("evaluation_policy_invalid_authoritative_execution_open: {error}")
    })?;
    if source_values.len() != available_timestamps.len() {
        return Err("v3 runtime source-domain availability length mismatch".to_string());
    }
    let mut output = NumericHistory::filled(source_values.len(), f64::NAN)?;
    for (index, (value, available)) in source_values
        .iter()
        .zip(available_timestamps.iter())
        .enumerate()
    {
        let available_ns = available.ok_or_else(|| {
            "evaluation_policy_invalid_source_availability: available timestamp contains null"
                .to_string()
        })?;
        if available_ns >= horizon_ns {
            output[index] = *value;
        }
    }
    Ok(StoredField::new(output))
}

fn reference_calendar(reference: &crate::market_data_kernel::ReferenceStream, specs: &[ComputedFieldSpec])
    -> Result<Option<crate::exchange_calendar::ExchangeCalendar>, String>
{
    use crate::exchange_calendar::{ExchangeCalendar, ExchangeCalendarId};
    if !specs.iter().any(|spec| matches!(spec.op.as_str(), "return.period_to_date" | "indicator.calendar_return")) {
        return Ok(None);
    }
    ExchangeCalendarId::from_bar_time_calendar_id(&reference.calendar_id)
        .map(|id| Some(ExchangeCalendar::new(id)))
        .ok_or_else(|| format!("unsupported sealed reference calendar: {}", reference.calendar_id))
}

fn compute_reference_source_fields(
    reference: &crate::market_data_kernel::ReferenceStream,
    source_values: &StoredField,
    computation_values: &StoredField,
    source_session_labels: &StringChunked,
    specs: &[ComputedFieldSpec],
) -> Result<BTreeMap<String, StoredField>, String> {
    for spec in specs {
        let Some(domain) = &spec.evaluation_domain else {
            return Err(format!(
                "v3 runtime source-domain field {} lacks evaluation_domain",
                spec.name
            ));
        };
        if domain.feature_id() != reference.feature_id {
            return Err(format!(
                "v3 runtime source-domain field {} crosses reference streams",
                spec.name
            ));
        }
    }

    let market_fields = BTreeMap::from([(
        reference.feature_id.trim().to_lowercase(),
        computation_values.clone(),
    )]);
    let calendar = reference_calendar(reference, specs)?;
    let mut computed = prepare_computed_fields_backed_with_calendars(
        computation_values.as_slice(),
        &market_fields,
        &DateView::Chunked(source_session_labels),
        computation_values.len(),
        1,
        specs,
        calendar.as_ref().map(std::slice::from_ref),
    )
    .map_err(|error| format!("v3 runtime source-domain computation failed: {error}"))?
    .fields;
    let mut source_fields = BTreeMap::from([(reference.feature_id.clone(), source_values.clone())]);
    for spec in specs {
        let name = spec.name.trim().to_lowercase();
        let values = computed.remove(&name).ok_or_else(|| {
            format!("v3 runtime source-domain field was not materialized: {name}")
        })?;
        source_fields.insert(name, values);
    }
    Ok(source_fields)
}

fn build_asof_reference_index<'data>(
    raw_rows: &ReferenceRowIndex<'data>,
) -> Vec<IndexedReferenceEvidence<'data>> {
    let mut indexed = raw_rows
        .source_ids
        .iter()
        .flatten()
        .zip(raw_rows.events.iter().flatten())
        .zip(raw_rows.available.iter().flatten())
        .enumerate()
        .map(
            |(source_index, ((source_id, event_ns), available_ns))| IndexedReferenceEvidence {
                source_id,
                source_index,
                event_ns,
                available_ns,
            },
        )
        .collect::<Vec<_>>();
    // Unique IDs make this a total order. Unstable sorting gives the same exact
    // deterministic sequence without allocating a second large sort buffer.
    indexed.sort_unstable_by(|left, right| {
        left.available_ns
            .cmp(&right.available_ns)
            .then_with(|| left.event_ns.cmp(&right.event_ns))
            .then_with(|| right.source_id.cmp(left.source_id))
    });
    indexed
}

fn select_asof_reference_evidence<'a, 'data>(
    indexed: &'a [IndexedReferenceEvidence<'data>],
    cutoff_ns: i64,
) -> Option<&'a IndexedReferenceEvidence<'data>> {
    let mut low = 0usize;
    let mut high = indexed.len();
    while low < high {
        let middle = low + (high - low) / 2;
        if indexed[middle].available_ns <= cutoff_ns {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    low.checked_sub(1).and_then(|index| indexed.get(index))
}

struct ValidatedReferenceSelection<'context> {
    mapping: &'context EligibilityMappingEvidence,
    destination_rows: &'context [usize],
    source_index: usize,
}

fn project_validated_reference_selections(
    context: &ReferenceProjectionContext,
    source_fields: BTreeMap<String, StoredField>,
    projected_eligible: Vec<bool>,
    selections: &[ValidatedReferenceSelection<'_>],
    _observer: &mut impl ProjectionOperationObserver,
) -> Result<BTreeMap<String, DataFrame>, String> {
    #[cfg(test)]
    _observer.projection_output_allocating();
    let length = context.execution_times.len();
    let mut eligibility_scratch_name = "_projection_eligible".to_string();
    while source_fields.contains_key(&eligibility_scratch_name) {
        eligibility_scratch_name.push('_');
    }
    if source_fields.len() > 128 {
        return Err("runtime_source_resource_error: projection column budget exceeded".into());
    }
    let mut selected_rows = RowHistory::filled(length, usize::MAX)?;
    for (index, selection) in selections.iter().enumerate() {
        for &row in selection.destination_rows {
            selected_rows[row] = index;
        }
    }
    let mut sink = PreparedFrameSink::new(context.spill_storage.as_deref());
    let block_rows = if context.spill_storage.is_some() {
        16_384
    } else {
        length.max(1)
    };
    for start in (0..length).step_by(block_rows) {
        _observer.raw_index_checkpoint(start)?;
        let end = (start + block_rows).min(length);
        let evidence = (start..end).map(|row| {
            selections
                .get(selected_rows[row])
                .map(|selection| selection.mapping)
        });
        let ids: Column = Series::new(
            "source_row_id".into(),
            evidence
                .clone()
                .map(|mapping| mapping.map(|mapping| mapping.source_row_id.as_str()))
                .collect::<Vec<_>>(),
        )
        .into();
        let events: Column = Series::new(
            "event_timestamp".into(),
            evidence
                .clone()
                .map(|mapping| mapping.map(|mapping| mapping.selected_event_timestamp.as_str()))
                .collect::<Vec<_>>(),
        )
        .into();
        let available: Column = Series::new(
            "available_timestamp".into(),
            evidence
                .map(|mapping| mapping.map(|mapping| mapping.selected_available_timestamp.as_str()))
                .collect::<Vec<_>>(),
        )
        .into();
        let eligible: Column = Series::new(
            eligibility_scratch_name.clone().into(),
            projected_eligible[start..end].to_vec(),
        )
        .into();
        let mut columns = vec![
            context.execution_times.slice(start as i64, end - start),
            eligible,
            ids,
            events,
            available,
        ];
        for (name, values) in &source_fields {
            let output = (start..end)
                .map(|row| {
                    selections
                        .get(selected_rows[row])
                        .map(|selection| values[selection.source_index])
                })
                .collect::<Vec<_>>();
            columns.push(Series::new(name.clone().into(), output).into());
        }
        sink.push(DataFrame::new(end - start, columns).map_err(|error| error.to_string())?)?;
    }
    drop(source_fields);
    let combined = sink.finish()?;
    let mut output = BTreeMap::new();
    for name in combined.get_column_names().iter().skip(5) {
        let mut eligible = combined
            .column(&eligibility_scratch_name)
            .map_err(|error| error.to_string())?
            .clone();
        eligible.rename(format!("{name}__eligible").into());
        let frame = DataFrame::new(
            length,
            vec![
                context.execution_times.clone(),
                combined
                    .column(name.as_str())
                    .map_err(|error| error.to_string())?
                    .clone(),
                eligible,
                combined
                    .column("source_row_id")
                    .map_err(|error| error.to_string())?
                    .clone(),
                combined
                    .column("event_timestamp")
                    .map_err(|error| error.to_string())?
                    .clone(),
                combined
                    .column("available_timestamp")
                    .map_err(|error| error.to_string())?
                    .clone(),
            ],
        )
        .map_err(|error| error.to_string())?;
        output.insert(name.to_string(), frame);
    }
    Ok(output)
}

fn build_asof_reference_frames(
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    source_fields: BTreeMap<String, StoredField>,
    raw_rows: ReferenceRowIndex<'_>,
    observer: &mut impl ProjectionOperationObserver,
) -> Result<BTreeMap<String, DataFrame>, String> {
    let previous_session = reference.feature_identity.alignment.uses_previous_source_session();
    // Calendar selections have already been recomputed from the sealed tables by replay.
    let indexed = if !previous_session && raw_rows.disk_positions.is_none() {
        Some(BoundedAsOfIndex::build(
            &raw_rows,
            asof_index_heap_budget(),
        )?)
    } else {
        None
    };

    let mappings = context
        .mappings_by_feature
        .get(&reference.feature_id)
        .map(Vec::as_slice)
        .unwrap_or(&[]);
    let mut mappings_by_destination = HashMap::new();
    for mapping in mappings {
        observer.mapping_row_consumed();
        let destination = validated_asof_destination_label(
            mapping.destination_session_label.as_deref(),
            mapping.destination_open_timestamp.as_deref(),
            mapping.order_cutoff_timestamp.as_deref(),
            &context.sessions,
        )?;
        if mappings_by_destination
            .insert(destination, mapping)
            .is_some()
        {
            return Err(
                "v3 runtime as-of eligibility mapping has duplicate destinations".to_string(),
            );
        }
    }

    let max_age_ns = parse_external_feature_max_age_ns(reference.availability_identity.max_age())
        .map_err(str::to_string)?;
    let mut projected_eligible = if context.execution_times.len() <= 64 * 1024 * 1024 {
        vec![false; context.execution_times.len()]
    } else {
        return Err(
            "runtime_source_resource_error: projection eligibility scratch budget exceeded".into(),
        );
    };
    let mut selections = Vec::new();

    let mut destination_labels = context.sessions.keys().cloned().collect::<Vec<_>>();
    destination_labels.sort();
    for destination in destination_labels {
        let window = context
            .sessions
            .get(&destination)
            .ok_or_else(|| format!("as-of destination session is missing: {destination}"))?;
        let open_ns = parse_utc_nanos(&window.open_timestamp).map_err(|error| error.to_string())?;
        let cutoff_ns = open_ns
            .checked_sub(1_000_000_000)
            .ok_or_else(|| "as-of reference destination cutoff underflow".to_string())?;
        let selected = match &indexed {
            _ if previous_session => {
                let Some(mapping) = mappings_by_destination.get(&destination) else {
                    continue;
                };
                let source_id = mapping.source_row_id.as_str();
                let evidence = raw_rows.get(&reference_source_key(&reference.feature_id, source_id))?
                    .ok_or("v3 runtime calendar selection source row is missing")?;
                if evidence.available_ns > cutoff_ns {
                    return Err("v3 runtime calendar selection missed the order cutoff".into());
                }
                Some(IndexedReferenceEvidence {
                    source_id,
                    source_index: evidence.source_index,
                    event_ns: evidence.event_ns,
                    available_ns: evidence.available_ns,
                })
            }
            Some(indexed) => indexed.select(&raw_rows, cutoff_ns)?,
            None => raw_rows.select_disk_asof(cutoff_ns)?,
        };
        let Some(selected) = selected else {
            // Sparse before-first destinations are valid and must not receive
            // a future source row as a placeholder.
            continue;
        };
        let mapping = mappings_by_destination
            .remove(&destination)
            .ok_or_else(|| {
                format!("v3 runtime as-of eligibility mapping is missing destination {destination}")
            })?;
        let mapping_key = reference_source_key(&reference.feature_id, &mapping.source_row_id);
        let selected_evidence = raw_rows
            .evidence(selected.source_index)
            .ok_or_else(|| "v3 runtime as-of reference index is inconsistent".to_string())?;
        if (raw_rows.feature_id, selected.source_id) != mapping_key
            || selected_evidence.source_session_label != mapping.source_session_label
            || format_timestamp(selected.event_ns)? != mapping.selected_event_timestamp
            || format_timestamp(selected.available_ns)? != mapping.selected_available_timestamp
        {
            return Err(
                "v3 runtime as-of eligibility mapping does not select the deterministic raw row"
                    .to_string(),
            );
        }
        let fresh = previous_session || reference_is_fresh(open_ns, selected.available_ns, max_age_ns)?;
        if fresh {
            if !mapping.eligible || mapping.reason != "eligible_available_by_cutoff" {
                return Err("v3 runtime as-of eligible reference reason is invalid".to_string());
            }
            observer.destination_bucket_lookup();
            let destination_rows = match context
                .destination_row_indices
                .rows_by_session
                .get(&destination)
            {
                Some(rows) => rows.as_slice(),
                None if context
                    .first_execution_session
                    .as_ref()
                    .is_some_and(|first| destination < *first) =>
                {
                    continue
                }
                None => {
                    return Err(format!(
                        "v3 runtime as-of destination has no execution rows: {destination}"
                    ));
                }
            };
            for row in destination_rows {
                observer.destination_row_touched();
                if projected_eligible[*row] {
                    return Err(
                        "v3 runtime as-of mapping has duplicate destination values".to_string()
                    );
                }
                projected_eligible[*row] = true;
            }
            selections.push(ValidatedReferenceSelection {
                mapping,
                destination_rows,
                source_index: selected.source_index,
            });
        } else if mapping.eligible || mapping.reason != "stale_by_max_age" {
            return Err("v3 runtime as-of stale reference reason is invalid".to_string());
        }
    }
    if !mappings_by_destination.is_empty() {
        return Err(
            "v3 runtime as-of eligibility mapping contains an orphan destination".to_string(),
        );
    }

    drop(indexed);
    drop(raw_rows);
    project_validated_reference_selections(
        context,
        source_fields,
        projected_eligible,
        &selections,
        observer,
    )
}

fn build_reference_frames_from_context_with_observer<O: ProjectionOperationObserver>(
    source: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    specs: &[ComputedFieldSpec],
    seed_context: Option<&EvaluationSeedContext>,
    observer: &mut O,
) -> Result<BTreeMap<String, DataFrame>, String> {
    let feature_column = reference_string_column(source, "feature_id")?;
    let id_column = reference_string_column(source, "source_row_id")?;
    let session_column = reference_string_column(source, "source_session_label")?;
    let event_column = reference_timestamp_column(source, "event_timestamp")?;
    let available_column = reference_timestamp_column(source, "available_timestamp")?;
    let feature_ids = feature_column.str().map_err(|error| error.to_string())?;
    let source_row_ids = id_column.str().map_err(|error| error.to_string())?;
    let source_session_labels = session_column.str().map_err(|error| error.to_string())?;
    let events = event_column.i64().map_err(|error| error.to_string())?;
    let available = available_column.i64().map_err(|error| error.to_string())?;
    let source_values = backed_float_values(source, "value")?;
    if [
        feature_ids.len(),
        source_row_ids.len(),
        source_session_labels.len(),
        events.len(),
        available.len(),
        source_values.len(),
    ]
    .iter()
    .any(|length| *length != source.height())
    {
        return Err("v3 runtime reference columns have inconsistent lengths".to_string());
    }
    let computation_values =
        backed_source_domain_values(&source_values, available, context, seed_context)?;
    let source_fields = compute_reference_source_fields(
        reference,
        &source_values,
        &computation_values,
        source_session_labels,
        specs,
    )?;
    // Projection owns its final fields; scratch histories must not overlap the
    // multi-million-row evidence index and destination column allocations.
    drop(computation_values);
    drop(source_values);
    let max_age_ns = parse_external_feature_max_age_ns(reference.availability_identity.max_age())
        .map_err(str::to_string)?;

    let mut raw_rows = ReferenceRowIndex::new(
        &reference.feature_id,
        source_row_ids,
        source_session_labels,
        events,
        available,
    )?;
    for (index, (feature_id, source_id)) in feature_ids
        .iter()
        .flatten()
        .zip(source_row_ids.iter().flatten())
        .enumerate()
    {
        if index % 4096 == 0 {
            observer.raw_index_checkpoint(index)?;
        }
        observer.raw_row_read();
        if feature_id != reference.feature_id {
            return Err("v3 runtime reference feature binding is invalid".to_string());
        }
        if raw_rows.insert_position(source_id, index)? {
            return Err("v3 runtime reference contains duplicate source_row_id".to_string());
        }
    }

    observer.raw_index_checkpoint(source_row_ids.len())?;
    raw_rows.finish_positions()?;

    #[cfg(test)]
    observer.raw_index_created(std::sync::Arc::downgrade(&raw_rows.lifetime_probe));

    if matches!(
        reference.feature_identity.alignment.policy_version,
        crate::engine_request::ExternalFeatureAlignmentPolicyV1::AsofAvailableV1
    ) {
        return build_asof_reference_frames(reference, context, source_fields, raw_rows, observer);
    }

    let raw_rows_by_session = raw_rows
        .disk_positions
        .is_none()
        .then(|| build_reference_session_index(&raw_rows));
    let mappings = context
        .mappings_by_feature
        .get(&reference.feature_id)
        .ok_or_else(|| "v3 runtime eligibility mapping feature is missing".to_string())?;
    let mut projected_eligible = if context.execution_times.len() <= 64 * 1024 * 1024 {
        vec![false; context.execution_times.len()]
    } else {
        return Err(
            "runtime_source_resource_error: projection eligibility scratch budget exceeded".into(),
        );
    };
    let mut selections = Vec::new();
    let mut mapped_sessions = HashSet::new();
    for mapping in mappings {
        observer.mapping_row_consumed();
        let source_session = &mapping.source_session_label;
        if !mapped_sessions.insert(source_session.clone()) {
            return Err("v3 runtime eligibility mapping is ambiguous".to_string());
        }
        let mapping_key = reference_source_key(&reference.feature_id, &mapping.source_row_id);
        let mapped_raw = raw_rows
            .get(&mapping_key)?
            .ok_or_else(|| "v3 runtime eligibility source row is missing".to_string())?;
        if mapped_raw.source_session_label != source_session.as_str() {
            return Err("v3 runtime eligibility source session is invalid".to_string());
        }
        let destination_cutoff_ns = context
            .sessions
            .get(source_session)
            .map(|window| {
                parse_utc_nanos(&window.open_timestamp)
                    .map_err(|error| error.to_string())?
                    .checked_sub(1_000_000_000)
                    .ok_or_else(|| "reference destination cutoff underflow".to_string())
            })
            .transpose()?;
        let (selected_key, raw, available_by_cutoff) = if let Some(sessions) = &raw_rows_by_session
        {
            let indices = sessions
                .get(source_session.as_str())
                .ok_or_else(|| "v3 runtime eligibility source session is missing".to_string())?;
            select_reference_evidence_with_observer(
                indices.iter().copied(),
                &raw_rows,
                destination_cutoff_ns,
                observer,
            )?
        } else {
            let selected = raw_rows
                .select_disk_session(source_session, destination_cutoff_ns)?
                .ok_or_else(|| "v3 runtime eligibility source session is missing".to_string())?;
            observer.raw_candidate_considered();
            selected
        };
        if selected_key != mapping_key {
            return Err(
                "v3 runtime eligibility mapping does not select the deterministic raw row"
                    .to_string(),
            );
        }
        if format_timestamp(raw.event_ns)? != mapping.selected_event_timestamp
            || format_timestamp(raw.available_ns)? != mapping.selected_available_timestamp
        {
            return Err("v3 runtime eligibility evidence does not match raw reference".to_string());
        }

        if available_by_cutoff {
            let destination = validated_destination_label(
                source_session,
                mapping.destination_session_label.as_deref(),
                mapping.destination_open_timestamp.as_deref(),
                mapping.order_cutoff_timestamp.as_deref(),
                &context.sessions,
            )?;
            let destination_open_ns = parse_utc_nanos(
                &context
                    .sessions
                    .get(&destination)
                    .ok_or_else(|| {
                        format!("reference destination session is missing: {destination}")
                    })?
                    .open_timestamp,
            )
            .map_err(|error| error.to_string())?;
            if reference_is_fresh(destination_open_ns, raw.available_ns, max_age_ns)? {
                if !mapping.eligible || mapping.reason != "eligible_available_by_cutoff" {
                    return Err("v3 runtime eligible reference reason is invalid".to_string());
                }
                observer.destination_bucket_lookup();
                let destination_rows = match context
                    .destination_row_indices
                    .rows_by_session
                    .get(&destination)
                {
                    Some(rows) => rows.as_slice(),
                    None if context
                        .first_execution_session
                        .as_ref()
                        .is_some_and(|first| destination < *first) =>
                    {
                        continue
                    }
                    None => {
                        return Err(format!(
                            "v3 runtime eligible destination has no execution rows: {destination}"
                        ));
                    }
                };
                for row in destination_rows {
                    observer.destination_row_touched();
                    if projected_eligible[*row] {
                        return Err(
                            "v3 runtime eligibility mapping has duplicate destination values"
                                .to_string(),
                        );
                    }
                    projected_eligible[*row] = true;
                }
                selections.push(ValidatedReferenceSelection {
                    mapping,
                    destination_rows,
                    source_index: raw.source_index,
                });
            } else if mapping.eligible || mapping.reason != "stale_by_max_age" {
                return Err("v3 runtime stale reference reason is invalid".to_string());
            }
        } else if destination_cutoff_ns.is_none() {
            if mapping.eligible
                || mapping.reason != "destination_session_missing"
                || mapping.destination_session_label.is_some()
                || mapping.destination_open_timestamp.is_some()
                || mapping.order_cutoff_timestamp.is_some()
            {
                return Err(
                    "v3 runtime missing-destination eligibility evidence is invalid".to_string(),
                );
            }
        } else {
            if mapping.eligible || mapping.reason != "available_after_cutoff" {
                return Err("v3 runtime ineligible reference reason is invalid".to_string());
            }
            let _destination = validated_destination_label(
                source_session,
                mapping.destination_session_label.as_deref(),
                mapping.destination_open_timestamp.as_deref(),
                mapping.order_cutoff_timestamp.as_deref(),
                &context.sessions,
            )?;
            if raw.available_ns <= destination_cutoff_ns.unwrap() {
                return Err("v3 runtime unavailable reference does not exceed cutoff".to_string());
            }
        }
    }
    let missing_sessions = match &raw_rows_by_session {
        Some(sessions) => {
            mapped_sessions.len() != sessions.len()
                || sessions
                    .keys()
                    .any(|session| !mapped_sessions.contains(*session))
        }
        // Every mapped session was proved to exist and duplicates rejected.
        // Equality with the disk distinct count therefore proves full coverage.
        None => {
            mapped_sessions.len()
                != raw_rows
                    .disk_positions
                    .as_ref()
                    .ok_or("reference disk index is missing")?
                    .session_count()?
        }
    };
    if missing_sessions {
        return Err("v3 runtime eligibility mapping has missing reference sessions".to_string());
    }

    // Evidence strings in the projection borrow the sealed mapping context,
    // not this raw-row index. All deterministic selection checks are complete.
    drop(raw_rows_by_session);
    drop(raw_rows);
    project_validated_reference_selections(
        context,
        source_fields,
        projected_eligible,
        &selections,
        observer,
    )
}

#[cfg(test)]
fn build_reference_frame_from_context_with_observer<O: ProjectionOperationObserver>(
    source: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    observer: &mut O,
) -> Result<DataFrame, String> {
    build_reference_frames_from_context_with_observer(
        source,
        reference,
        context,
        &[],
        None,
        observer,
    )?
    .remove(&reference.feature_id)
    .ok_or_else(|| "v3 runtime base reference field was not projected".to_string())
}

#[cfg(test)]
fn build_reference_frame_from_context(
    source: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
) -> Result<DataFrame, String> {
    let mut observer = NoopProjectionOperationObserver;
    build_reference_frame_from_context_with_observer(source, reference, context, &mut observer)
}

#[cfg(test)]
fn build_reference_frame(
    source: &DataFrame,
    eligibility_mapping: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    execution_timeline: &DataFrame,
    session_windows: &[MarketDataSessionWindowV2],
) -> Result<DataFrame, String> {
    let context = build_reference_projection_context(
        eligibility_mapping,
        execution_timeline,
        session_windows,
    )?;
    build_reference_frame_from_context(source, reference, &context)
}

fn duration_ns(spec: &ContractBarSpecV1) -> Result<i64, String> {
    let step = i64::from(spec.step);
    match spec.unit {
        ContractBarUnitV1::Minute => step.checked_mul(60_000_000_000),
        ContractBarUnitV1::Hour => step.checked_mul(3_600_000_000_000),
        _ => None,
    }
    .ok_or_else(|| "v3 runtime intraday duration is invalid".to_string())
}

fn bar_bounds(
    event: &str,
    available: &str,
    execution: &MarketDataExecutionStreamV2,
    session: &MarketDataSessionWindowV2,
) -> Result<(String, String), String> {
    let event_ns = parse_utc_nanos(event).map_err(|error| error.to_string())?;
    let available_ns = parse_utc_nanos(available).map_err(|error| error.to_string())?;
    let session_open_ns =
        parse_utc_nanos(&session.open_timestamp).map_err(|error| error.to_string())?;
    let session_close_ns =
        parse_utc_nanos(&session.close_timestamp).map_err(|error| error.to_string())?;
    let (open_ns, close_ns) = if execution.bar_spec.unit == ContractBarUnitV1::Day {
        if execution.bar_spec.step != 1 {
            return Err("v3 runtime direct daily execution requires step 1".to_string());
        }
        let expected_event = match execution.timestamp_semantics.timestamp_convention {
            BarTimestampConventionV1::BarOpen => session_open_ns,
            BarTimestampConventionV1::BarClose => session_close_ns,
        };
        if event_ns != expected_event {
            return Err(format!(
                "v3 runtime event timestamp does not match the declared daily convention at {}",
                session.session_label
            ));
        }
        (session_open_ns, session_close_ns)
    } else {
        let duration = duration_ns(&execution.bar_spec)?;
        match execution.timestamp_semantics.timestamp_convention {
            BarTimestampConventionV1::BarOpen => (
                event_ns,
                event_ns
                    .checked_add(duration)
                    .ok_or_else(|| "v3 runtime bar close timestamp overflow".to_string())?,
            ),
            BarTimestampConventionV1::BarClose => (
                event_ns
                    .checked_sub(duration)
                    .ok_or_else(|| "v3 runtime bar open timestamp overflow".to_string())?,
                event_ns,
            ),
        }
    };
    if open_ns < session_open_ns
        || close_ns > session_close_ns
        || open_ns >= close_ns
        || available_ns < close_ns
    {
        return Err(format!("v3 runtime bar lifecycle is invalid at {event}"));
    }
    Ok((format_timestamp(open_ns)?, format_timestamp(close_ns)?))
}

fn format_timestamp(ns: i64) -> Result<String, String> {
    chrono::DateTime::<chrono::Utc>::from_timestamp(
        ns.div_euclid(1_000_000_000),
        ns.rem_euclid(1_000_000_000) as u32,
    )
    .map(|value| value.to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true))
    .ok_or_else(|| "v3 runtime timestamp is out of range".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine_request::{
        BarAggregationKindV1, BarAvailabilityPolicyV1, BarIntervalBoundaryV1, BarPriceTypeV1,
        BarSessionScopeV1, BarStreamRoleV1, BarStreamSourceV1, BarStreamV1,
        BarTimestampSemanticsV1, CalendarIdentityV1, ContractBarAlignmentV1,
        ExternalFeatureAlignmentPolicyV1, MaterializedCoverageV1, RequestCoverageContractV1,
        StreamRequestCoverageV1, WindowIdentityBoundaryV1, WindowIdentityKindV1, WindowIdentityV1,
    };
    use crate::engine_runtime::{
        execute_engine_request_batch_v3, execute_engine_request_v3,
        EngineRequestBatchExecutionV3Input, EngineRequestExecutionV3Input, ResultMaterializationV1,
    };
    use crate::engine_service::{
        handle_engine_service_request, EngineOperation, EngineResourceBudget, EngineServiceCommand,
        EngineServiceRequest, EngineServiceStatus, ENGINE_SERVICE_PROTOCOL_VERSION,
    };
    use crate::market_data_kernel::{
        seal_market_data_bundle_v3, AvailabilityIdentity, BarSpec,
        ExecutionStream as SealedExecutionStream, ExecutionTimestampSemantics,
        ExternalFeatureSourceIdentity, MarketDataBundleV3SealInput, ReferenceSource,
        ReferenceStream,
    };
    use arrow_array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
        TimestampNanosecondArray,
    };
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};
    use parquet::arrow::ArrowWriter;
    use serde_json::{json, Value};
    use std::fs::File;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use tempfile::TempDir;

    const XM2A_MANIFEST_FIXTURE: &str = include_str!(
        "../../../backtester/contracts/runtime/examples/market-data-bundle-v3.example.json"
    );
    const XM2A_ENGINE_REQUEST_FIXTURE: &str = include_str!(
        "../../../backtester/contracts/runtime/examples/engine-request-profile-fixtures-v2.json"
    );

    fn xm2a_fixture_tables() -> PathBuf {
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tests/fixtures/v230/cross-market-replay-v1/tables")
    }

    fn xm2a_raw_ingress() -> TempDir {
        let ingress = tempfile::tempdir().expect("XM-2A raw ingress tempdir");
        let target = ingress.path().join("tables");
        std::fs::create_dir(&target).expect("XM-2A raw ingress tables");
        for name in [
            "execution_rows.parquet",
            "reference_market_direction.parquet",
            "session_windows_xnys.parquet",
            "session_windows_xkrx.parquet",
        ] {
            std::fs::copy(xm2a_fixture_tables().join(name), target.join(name))
                .expect("XM-2A copy raw ingress table");
        }
        assert!(!target.join("eligibility_mapping.parquet").exists());
        ingress
    }

    fn xm2d_write_five_destination_ingress(ingress: &TempDir) {
        let tables = ingress.path().join("tables");
        let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
        let execution_schema = Arc::new(Schema::new(vec![
            Field::new("source_row_id", ArrowDataType::Utf8, false),
            Field::new("execution_stream_id", ArrowDataType::Utf8, false),
            Field::new("symbol", ArrowDataType::Utf8, false),
            Field::new("session_label", ArrowDataType::Utf8, false),
            Field::new(
                "event_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new(
                "available_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new("open", ArrowDataType::Float64, false),
            Field::new("high", ArrowDataType::Float64, false),
            Field::new("low", ArrowDataType::Float64, false),
            Field::new("close", ArrowDataType::Float64, false),
            Field::new("volume", ArrowDataType::Float64, false),
        ]));
        let labels = [
            "2024-03-08",
            "2024-03-11",
            "2024-07-03",
            "2024-07-05",
            "2024-07-08",
        ];
        let events = [
            "2024-03-08T21:00:00Z",
            "2024-03-11T20:00:00Z",
            "2024-07-03T20:00:00Z",
            "2024-07-05T20:00:00Z",
            "2024-07-08T20:00:00Z",
        ];
        let event_nanos = events
            .iter()
            .map(|value| parse_utc_nanos(value).expect("XM-2D J1 execution event"))
            .collect::<Vec<_>>();
        let available_nanos = event_nanos
            .iter()
            .map(|value| value + 1_000_000_000)
            .collect::<Vec<_>>();
        let execution_batch = RecordBatch::try_new(
            Arc::clone(&execution_schema),
            vec![
                Arc::new(StringArray::from(
                    [
                        "sndk-20240308",
                        "sndk-20240311",
                        "sndk-20240703",
                        "sndk-20240705",
                        "sndk-20240708",
                    ]
                    .to_vec(),
                )) as ArrayRef,
                Arc::new(StringArray::from(vec!["execution_1d"; 5])) as ArrayRef,
                Arc::new(StringArray::from(vec!["SNDK"; 5])) as ArrayRef,
                Arc::new(StringArray::from(labels.to_vec())) as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(event_nanos).with_timezone("UTC"))
                    as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(available_nanos).with_timezone("UTC"))
                    as ArrayRef,
                Arc::new(Float64Array::from(vec![50.0, 51.0, 52.0, 53.0, 54.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![51.0, 52.0, 53.0, 54.0, 55.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![49.0, 50.0, 51.0, 52.0, 53.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![50.5, 51.5, 52.5, 53.5, 54.5])) as ArrayRef,
                Arc::new(Float64Array::from(vec![100.0; 5])) as ArrayRef,
            ],
        )
        .expect("XM-2D J1 five execution rows");
        let mut execution_writer = ArrowWriter::try_new(
            File::create(tables.join("execution_rows.parquet")).expect("XM-2D J1 execution target"),
            Arc::clone(&execution_schema),
            None,
        )
        .expect("XM-2D J1 execution writer");
        execution_writer
            .write(&execution_batch)
            .expect("XM-2D J1 execution write");
        execution_writer.close().expect("XM-2D J1 execution close");

        let session_schema = Arc::new(Schema::new(vec![
            Field::new("calendar_id", ArrowDataType::Utf8, false),
            Field::new("session_label", ArrowDataType::Utf8, false),
            Field::new(
                "open_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new(
                "close_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new("session_kind", ArrowDataType::Utf8, false),
        ]));
        let opens = [
            "2024-03-08T14:30:00Z",
            "2024-03-11T13:30:00Z",
            "2024-07-03T13:30:00Z",
            "2024-07-05T13:30:00Z",
            "2024-07-08T13:30:00Z",
        ];
        let closes = [
            "2024-03-08T21:00:00Z",
            "2024-03-11T20:00:00Z",
            "2024-07-03T20:00:00Z",
            "2024-07-05T20:00:00Z",
            "2024-07-08T20:00:00Z",
        ];
        let open_nanos = opens
            .iter()
            .map(|value| parse_utc_nanos(value).expect("XM-2D J1 session open"))
            .collect::<Vec<_>>();
        let close_nanos = closes
            .iter()
            .map(|value| parse_utc_nanos(value).expect("XM-2D J1 session close"))
            .collect::<Vec<_>>();
        let session_batch = RecordBatch::try_new(
            Arc::clone(&session_schema),
            vec![
                Arc::new(StringArray::from(vec!["XNYS"; 5])) as ArrayRef,
                Arc::new(StringArray::from(labels.to_vec())) as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(open_nanos).with_timezone("UTC"))
                    as ArrayRef,
                Arc::new(TimestampNanosecondArray::from(close_nanos).with_timezone("UTC"))
                    as ArrayRef,
                Arc::new(StringArray::from(vec!["full"; 5])) as ArrayRef,
            ],
        )
        .expect("XM-2D J1 five sessions");
        let mut session_writer = ArrowWriter::try_new(
            File::create(tables.join("session_windows_xnys.parquet"))
                .expect("XM-2D J1 session target"),
            Arc::clone(&session_schema),
            None,
        )
        .expect("XM-2D J1 session writer");
        session_writer
            .write(&session_batch)
            .expect("XM-2D J1 session write");
        session_writer.close().expect("XM-2D J1 session close");
    }

    fn xm2a_write_before_first_destination_ingress(ingress: &TempDir) {
        let tables = ingress.path().join("tables");
        let utc: Option<Arc<str>> = Some(Arc::from("UTC"));
        let execution_schema = Arc::new(Schema::new(vec![
            Field::new("source_row_id", ArrowDataType::Utf8, false),
            Field::new("execution_stream_id", ArrowDataType::Utf8, false),
            Field::new("symbol", ArrowDataType::Utf8, false),
            Field::new("session_label", ArrowDataType::Utf8, false),
            Field::new(
                "event_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new(
                "available_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new("open", ArrowDataType::Float64, false),
            Field::new("high", ArrowDataType::Float64, false),
            Field::new("low", ArrowDataType::Float64, false),
            Field::new("close", ArrowDataType::Float64, false),
            Field::new("volume", ArrowDataType::Float64, false),
        ]));
        let before_first_event =
            parse_utc_nanos("2024-03-01T21:00:00Z").expect("before-first execution event");
        let before_first_open =
            parse_utc_nanos("2024-03-01T14:30:00Z").expect("before-first session open");
        let before_first_available = before_first_event + 1_000_000_000;
        let execution_batch = RecordBatch::try_new(
            Arc::clone(&execution_schema),
            vec![
                Arc::new(StringArray::from(vec!["sndk-before-first"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["execution_1d"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["SNDK"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["2024-03-01"])) as ArrayRef,
                Arc::new(
                    TimestampNanosecondArray::from(vec![before_first_event]).with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(
                    TimestampNanosecondArray::from(vec![before_first_available])
                        .with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(Float64Array::from(vec![50.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![51.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![49.0])) as ArrayRef,
                Arc::new(Float64Array::from(vec![50.5])) as ArrayRef,
                Arc::new(Float64Array::from(vec![100.0])) as ArrayRef,
            ],
        )
        .expect("before-first execution batch");
        let mut execution_writer = ArrowWriter::try_new(
            File::create(tables.join("execution_rows.parquet")).expect("before-first execution"),
            Arc::clone(&execution_schema),
            None,
        )
        .expect("before-first execution writer");
        execution_writer
            .write(&execution_batch)
            .expect("before-first execution write");
        execution_writer
            .close()
            .expect("before-first execution close");

        let session_schema = Arc::new(Schema::new(vec![
            Field::new("calendar_id", ArrowDataType::Utf8, false),
            Field::new("session_label", ArrowDataType::Utf8, false),
            Field::new(
                "open_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc.clone()),
                false,
            ),
            Field::new(
                "close_timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, utc),
                false,
            ),
            Field::new("session_kind", ArrowDataType::Utf8, false),
        ]));
        let session_batch = RecordBatch::try_new(
            Arc::clone(&session_schema),
            vec![
                Arc::new(StringArray::from(vec!["XNYS"])) as ArrayRef,
                Arc::new(StringArray::from(vec!["2024-03-01"])) as ArrayRef,
                Arc::new(
                    TimestampNanosecondArray::from(vec![before_first_open]).with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(
                    TimestampNanosecondArray::from(vec![before_first_event]).with_timezone("UTC"),
                ) as ArrayRef,
                Arc::new(StringArray::from(vec!["full"])) as ArrayRef,
            ],
        )
        .expect("before-first session batch");
        let mut session_writer = ArrowWriter::try_new(
            File::create(tables.join("session_windows_xnys.parquet"))
                .expect("before-first session"),
            Arc::clone(&session_schema),
            None,
        )
        .expect("before-first session writer");
        session_writer
            .write(&session_batch)
            .expect("before-first session write");
        session_writer.close().expect("before-first session close");
    }

    fn xm2a_remove_late_reference_rows(ingress: &TempDir) {
        let path = ingress
            .path()
            .join("tables/reference_market_direction.parquet");
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(&path).expect("reference source for reuse"),
        )
        .expect("reference reuse reader");
        let schema = builder.schema().clone();
        let mut reader = builder.build().expect("reference reuse batches");
        let batch = reader
            .next()
            .expect("reference reuse batch")
            .expect("reference reuse batch is valid");
        assert_eq!(batch.num_rows(), 5);
        assert!(reader.next().is_none());
        let retained_input = batch.slice(0, 3);
        let value_index = schema.index_of("value").expect("reference value");
        let mut columns = retained_input.columns().to_vec();
        let values = batch
            .column(value_index)
            .as_any()
            .downcast_ref::<Float64Array>()
            .expect("reference values");
        let mut retained_values = (0..3).map(|row| values.value(row)).collect::<Vec<_>>();
        // Make the source-domain oracle non-flat: a destination-domain SMA
        // over the already filled grid would incorrectly produce -1 at the
        // final reused destination, while source-domain SMA2 stays at 0.
        retained_values[2] = -1.0;
        columns[value_index] = Arc::new(Float64Array::from(retained_values)) as ArrayRef;
        let retained_batch = RecordBatch::try_new(Arc::clone(&schema), columns)
            .expect("reference reuse retained batch");
        let mut writer = ArrowWriter::try_new(
            File::create(&path).expect("reference reuse target"),
            Arc::clone(&schema),
            None,
        )
        .expect("reference reuse writer");
        writer
            .write(&retained_batch)
            .expect("reference reuse write");
        writer.close().expect("reference reuse close");
    }

    fn xm2a_set_reference_available_times(ingress: &TempDir, available_times: &[i64]) {
        let path = ingress
            .path()
            .join("tables/reference_market_direction.parquet");
        let builder = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(&path).expect("reference cutoff source"),
        )
        .expect("reference cutoff reader");
        let schema = builder.schema().clone();
        let mut reader = builder.build().expect("reference cutoff batches");
        let batch = reader
            .next()
            .expect("reference cutoff batch")
            .expect("reference cutoff batch is valid");
        assert!(reader.next().is_none());
        assert_eq!(batch.num_rows(), available_times.len());
        let index = schema
            .index_of("available_timestamp")
            .expect("reference available timestamp");
        let mut columns = batch.columns().to_vec();
        let source = batch
            .column(index)
            .as_any()
            .downcast_ref::<TimestampNanosecondArray>()
            .expect("reference available timestamp type");
        assert_eq!(source.len(), available_times.len());
        columns[index] =
            Arc::new(TimestampNanosecondArray::from(available_times.to_vec()).with_timezone("UTC"))
                as ArrayRef;
        let replaced = RecordBatch::try_new(Arc::clone(&schema), columns)
            .expect("reference cutoff replacement batch");
        let mut writer = ArrowWriter::try_new(
            File::create(&path).expect("reference cutoff target"),
            Arc::clone(&schema),
            None,
        )
        .expect("reference cutoff writer");
        writer.write(&replaced).expect("reference cutoff write");
        writer.close().expect("reference cutoff close");
    }

    fn xm2a_set_max_age(identity: &mut AvailabilityIdentity, value: &str) {
        match identity {
            AvailabilityIdentity::ProviderSessionClosePlusAssumedLag { max_age, .. }
            | AvailabilityIdentity::ProviderBarClosePlusAssumedLag { max_age, .. }
            | AvailabilityIdentity::ExplicitColumn { max_age, .. } => {
                *max_age = value.to_string();
            }
        }
    }

    fn xm2a_use_explicit_reference_availability(manifest: &mut MarketDataBundleV3) {
        let stream = &mut manifest.reference_streams[0];
        stream.source = ReferenceSource::LocalFile {
            path: "reference_market_direction.parquet".to_string(),
            event_time_column: "event_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
        };
        stream.availability_identity = AvailabilityIdentity::ExplicitColumn {
            lag: "PT0S".to_string(),
            lag_semantics: "not_applicable_explicit_column".to_string(),
            identity_component: "explicit_available_time".to_string(),
            event_time_field: "event_timestamp".to_string(),
            available_time_field: "available_timestamp".to_string(),
            max_age: "P1D".to_string(),
        };
        stream.feature_identity.source = ExternalFeatureSourceIdentity::LocalFile {
            path: "reference_market_direction.parquet".to_string(),
            event_time_column: "event_timestamp".to_string(),
            available_time_column: "available_timestamp".to_string(),
        };
        stream.feature_identity.availability = AvailabilityIdentity::ExplicitColumn {
            lag: "PT0S".to_string(),
            lag_semantics: "not_applicable_explicit_column".to_string(),
            identity_component: "explicit_available_time".to_string(),
            event_time_field: "event_timestamp".to_string(),
            available_time_field: "available_timestamp".to_string(),
            max_age: "P1D".to_string(),
        };
        manifest
            .lineage
            .references
            .get_mut(&stream.feature_id)
            .expect("reference lineage")
            .availability_model = "explicit_column:PT0S:explicit_available_time".to_string();
    }

    fn xm2a_asof_manifest() -> MarketDataBundleV3 {
        let mut manifest: MarketDataBundleV3 =
            serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("XM-2A v3 fixture");
        manifest
            .tables
            .eligibility_mapping
            .as_mut()
            .expect("XM-2A eligibility declaration")
            .row_count = 0;
        manifest.mapping_derivation_policy.policy_id =
            "cross_market_session_eligibility.v2".to_string();
        manifest.mapping_derivation_policy.session_relation =
            "latest_available_at_destination_cutoff".to_string();
        for stream in &mut manifest.reference_streams {
            stream.feature_identity.alignment.policy_version =
                ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
            stream.feature_identity.alignment.session_relation =
                "latest_available_at_destination_cutoff".to_string();
            stream.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
        }
        manifest
            .lineage
            .source_units
            .get_mut("eligibility_mapping")
            .expect("XM-2A mapping lineage")[0]
            .unit_id = "cross_market_session_eligibility.v2".to_string();
        manifest
    }

    #[test]
    fn runtime_replay_retains_reference_calendar_for_previous_session_proof() {
        let ingress = xm2a_raw_ingress();
        let (_output, manifest, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let reference = &manifest.reference_streams[0];
        assert_ne!(reference.session_window_table, manifest.execution_stream.session_window_table);
        let source_table = &manifest.tables.session_windows[&reference.session_window_table];
        let plan = RuntimeReplayTables::from_manifest(&manifest, true).expect("runtime table selection");
        let mut collector = RuntimeReplayFrameCollector::new(plan.table_ids());
        replay_market_data_bundle_v3_with_consumer(
            MarketDataBundleV3ReplayInput {
                manifest: manifest.clone(),
                bundle_root: bundle_root.to_string_lossy().into_owned(),
                batch_rows: 8_192,
            },
            &mut collector,
        )
        .expect("replay sealed cross-calendar fixture");
        assert!(collector.take(&source_table.table_id).expect("source calendar").height() > 0);
    }

    fn xm2a_asof_request_value(manifest: &MarketDataBundleV3) -> Value {
        let fixture: Value =
            serde_json::from_str(XM2A_ENGINE_REQUEST_FIXTURE).expect("XM-2A request fixture");
        let mut request = fixture["requests"][0].clone();
        request["strategy"]["stream_binding"]["execution_stream_id"] = json!("execution_1d");
        request["strategy"]["stream_binding"]["decision_stream_id"] = json!("execution_1d");
        request["strategy"]["decision_plan"]["computed_fields"] = json!([]);
        request["data_requirements"]["symbols"] = json!(["SNDK"]);
        request["data_requirements"]["universe_config"]["symbols"] = json!(["SNDK"]);
        request["data_requirements"]["bar_time"]["streams"][0]["stream_id"] = json!("execution_1d");
        if let Some(account) = request["simulation"]["account"].as_object_mut() {
            account.insert("starting_balance".to_string(), json!(100.0));
            account.remove("starting_balance_atoms");
            account.remove("dividend_settlement_policy");
            account.remove("dividend_reinvestment_policy");
        }
        if let Some(sim) = request["simulation"].as_object_mut() {
            sim.remove("cash_quantity_capability");
            sim.remove("instrument_terms");
        }
        let mut feature_identity =
            serde_json::to_value(&manifest.reference_streams[0].feature_identity)
                .expect("XM-2A feature identity");
        feature_identity["availability"]["display_value"] = json!("XM-2A fixture availability");
        request["data_requirements"]["external_features"] = json!([feature_identity]);
        request
    }

    fn xm2a_asof_request(manifest: &MarketDataBundleV3) -> EngineRequestV2 {
        serde_json::from_value(xm2a_asof_request_value(manifest))
            .expect("XM-2A request must deserialize")
    }

    fn xm2a_asof_request_with_sma2(manifest: &MarketDataBundleV3) -> EngineRequestV2 {
        let mut request = xm2a_asof_request_value(manifest);
        request["strategy"]["decision_plan"]["computed_fields"] = json!([{
            "name": "reference_sma2",
            "op": "indicator.sma",
            "source": "reference_market_direction",
            "period": 2,
            "evaluation_domain": {
                "kind": "reference_stream",
                "feature_id": "reference_market_direction"
            }
        }]);
        serde_json::from_value(request).expect("XM-2A SMA2 request must deserialize")
    }

    fn xm2d_add_fixture_selection_specs(request: &mut EngineRequestV2) {
        request.strategy.decision_plan.computed_fields.extend([
            json!({
                "name": "momentum_60",
                "op": "indicator.momentum",
                "source": "close",
                "period": 60
            }),
            json!({
                "name": "sma_200",
                "op": "indicator.sma",
                "source": "close",
                "period": 200
            }),
        ]);
    }

    fn xm2d_seal_asof_manifest(
        manifest: MarketDataBundleV3,
        ingress: &TempDir,
    ) -> (TempDir, MarketDataBundleV3, PathBuf) {
        let output = tempfile::tempdir().expect("XM-2D focused seal output");
        let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
            draft_manifest: manifest,
            ingress_root: ingress.path().to_string_lossy().into_owned(),
            output_root: output.path().to_string_lossy().into_owned(),
            batch_rows: 2,
        })
        .expect("XM-2D focused real raw seal");
        let bundle_root = PathBuf::from(&report.bundle_root);
        let sealed: MarketDataBundleV3 = serde_json::from_slice(
            &std::fs::read(bundle_root.join("manifest.json"))
                .expect("XM-2D focused sealed manifest"),
        )
        .expect("XM-2D focused sealed manifest JSON");
        (output, sealed, bundle_root)
    }

    fn timestamp_column(name: &str, values: &[i64]) -> Column {
        Series::new(name.into(), values)
            .cast(&DataType::Datetime(
                TimeUnit::Nanoseconds,
                Some(TimeZone::UTC),
            ))
            .unwrap()
            .into()
    }

    fn optional_timestamp_column(name: &str, values: &[Option<i64>]) -> Column {
        Series::new(name.into(), values)
            .cast(&DataType::Datetime(
                TimeUnit::Nanoseconds,
                Some(TimeZone::UTC),
            ))
            .unwrap()
            .into()
    }

    #[test]
    fn validated_record_batch_conversion_preserves_all_sealed_logical_types() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("text", ArrowDataType::Utf8, true),
            Field::new(
                "timestamp",
                ArrowDataType::Timestamp(arrow_schema::TimeUnit::Nanosecond, Some("UTC".into())),
                true,
            ),
            Field::new("float", ArrowDataType::Float64, true),
            Field::new("integer", ArrowDataType::Int64, true),
            Field::new("flag", ArrowDataType::Boolean, true),
        ]));
        let arrays: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(vec![Some("alpha"), None])),
            Arc::new(
                TimestampNanosecondArray::from(vec![Some(1_704_153_600_000_000_000), None])
                    .with_timezone("UTC"),
            ),
            Arc::new(Float64Array::from(vec![Some(1.25), None])),
            Arc::new(Int64Array::from(vec![Some(7), None])),
            Arc::new(BooleanArray::from(vec![Some(true), None])),
        ];
        let batch = RecordBatch::try_new(schema, arrays).unwrap();

        let frame = validated_record_batch_to_frame(&batch).unwrap();

        assert_eq!(frame.height(), 2);
        assert_eq!(
            optional_string_values(&frame, "text").unwrap(),
            vec![Some("alpha".into()), None]
        );
        assert!(matches!(
            frame.column("timestamp").unwrap().dtype(),
            DataType::Datetime(TimeUnit::Nanoseconds, timezone)
                if TimeZone::eq_none_as_utc(timezone.as_ref(), Some(&TimeZone::UTC))
        ));
        assert_eq!(
            frame
                .column("float")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(1.25), None]
        );
        assert_eq!(
            frame
                .column("integer")
                .unwrap()
                .i64()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(7), None]
        );
        assert_eq!(
            frame
                .column("flag")
                .unwrap()
                .bool()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(true), None]
        );
    }

    fn execution_stream(
        timestamp_convention: BarTimestampConventionV1,
    ) -> MarketDataExecutionStreamV2 {
        MarketDataExecutionStreamV2 {
            stream_id: "execution_1m".to_string(),
            role: MarketDataExecutionRoleV2::Execution,
            source: MarketDataExternalSourceV2 {
                kind: MarketDataExternalSourceKindV2::External,
                provider_id: "fixture".to_string(),
            },
            session_scope: BarSessionScopeV1::Regular,
            row_key_kind: MarketDataIndexKind::EventTimestamp,
            bar_spec: ContractBarSpecV1 {
                aggregation: BarAggregationKindV1::Time,
                step: 1,
                unit: ContractBarUnitV1::Minute,
                price_type: BarPriceTypeV1::Last,
                alignment: ContractBarAlignmentV1::SessionOpen,
            },
            timestamp_semantics: MarketDataTimestampSemanticsV2 {
                timestamp_convention,
                interval_boundary: match timestamp_convention {
                    BarTimestampConventionV1::BarOpen => BarIntervalBoundaryV1::LeftClosedRightOpen,
                    BarTimestampConventionV1::BarClose => {
                        BarIntervalBoundaryV1::LeftOpenRightClosed
                    }
                },
                external_execution_sequence_column: "external_execution_sequence".to_string(),
                bar_open_time_column: "bar_open_timestamp".to_string(),
                bar_close_time_column: "bar_close_timestamp".to_string(),
                available_time_column: "available_timestamp".to_string(),
                session_label_column: "session_label".to_string(),
                availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
            },
            timeline_table: "execution_timeline".to_string(),
            ohlcv_tables: MarketDataOhlcvBindingsV2 {
                open: "open".to_string(),
                high: "high".to_string(),
                low: "low".to_string(),
                close: "close".to_string(),
                volume: "volume".to_string(),
            },
        }
    }

    fn request_execution_stream() -> BarStreamV1 {
        BarStreamV1 {
            stream_id: "execution_1m".to_string(),
            role: BarStreamRoleV1::Execution,
            source: BarStreamSourceV1::External {
                provider_id: "fixture".to_string(),
            },
            bar_spec: ContractBarSpecV1 {
                aggregation: BarAggregationKindV1::Time,
                step: 1,
                unit: ContractBarUnitV1::Minute,
                price_type: BarPriceTypeV1::Last,
                alignment: ContractBarAlignmentV1::SessionOpen,
            },
            timestamp_semantics: BarTimestampSemanticsV1 {
                timestamp_convention: BarTimestampConventionV1::BarOpen,
                interval_boundary: BarIntervalBoundaryV1::LeftClosedRightOpen,
                bar_open_time_column: "bar_open_timestamp".to_string(),
                bar_close_time_column: "bar_close_timestamp".to_string(),
                available_time_column: "available_timestamp".to_string(),
                session_label_column: "session_label".to_string(),
                availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
            },
        }
    }

    fn sealed_execution_stream() -> SealedExecutionStream {
        SealedExecutionStream {
            archived_contract_spec_sha256: None,
            account_inputs: None,
            market_type: None,
            stream_id: "execution_1m".to_string(),
            role: "execution".to_string(),
            symbols: vec!["AAA".to_string()],
            provider_id: "fixture".to_string(),
            connector_id: "fixture_rust_v1".to_string(),
            calendar_id: "XNYS".to_string(),
            timezone: "America/New_York".to_string(),
            session_scope: BarSessionScopeV1::Regular,
            price_basis: BarPriceBasisV1::Raw,
            bar_spec: BarSpec {
                aggregation: "time".to_string(),
                step: 1,
                unit: "minute".to_string(),
                price_type: "last".to_string(),
                partial_final_bar_policy: "omit".to_string(),
            },
            timestamp_semantics: ExecutionTimestampSemantics {
                timestamp_convention: BarTimestampConventionV1::BarOpen,
                interval_boundary: BarIntervalBoundaryV1::LeftClosedRightOpen,
                availability_policy: BarAvailabilityPolicyV1::ExplicitTimestamp,
            },
            table: "execution_rows".to_string(),
            session_window_table: "XNYS".to_string(),
            request_coverage: None,
        }
    }

    fn reference_stream() -> ReferenceStream {
        let availability_identity = AvailabilityIdentity::ExplicitColumn {
            lag: "PT0S".to_string(),
            lag_semantics: "not_applicable_explicit_column".to_string(),
            identity_component: "explicit_available_time".to_string(),
            event_time_field: "event_timestamp".to_string(),
            available_time_field: "available_timestamp".to_string(),
            max_age: "P1D".to_string(),
        };
        let feature_identity = serde_json::from_value(serde_json::json!({
            "schema_version": "external_feature_time.v1",
            "contract_id": "lo2cin4bt.external_feature_time.v1",
            "feature_id": "reference_market_direction",
            "source": {
                "kind": "local_file",
                "path": "reference.csv",
                "event_time_column": "event_timestamp",
                "available_time_column": "available_timestamp"
            },
            "field": "value",
            "bar_spec": {
                "aggregation": "time",
                "step": 1,
                "unit": "day",
                "price_type": "last",
                "partial_final_bar_policy": "omit"
            },
            "calendar_id": "XKRX",
            "timezone": "Asia/Seoul",
            "availability": {
                "model": "explicit_column",
                "lag": "PT0S",
                "lag_semantics": "not_applicable_explicit_column",
                "identity_component": "explicit_available_time",
                "event_time_field": "event_timestamp",
                "available_time_field": "available_timestamp",
                "max_age": "P1D"
            },
            "alignment": {
                "destination_execution_stream_id": "execution_1m",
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
            },
            "validator_replay": {
                "source": "raw_market_data_bundle_v3_tables",
                "policy": "non_circular_recompute",
                "evidence_fields": [
                    "source_row_id",
                    "value",
                    "event_timestamp",
                    "available_timestamp",
                    "source_session_label",
                    "destination_session_label",
                    "order_cutoff_timestamp",
                    "destination_open_timestamp",
                    "scheduled_close_timestamp"
                ]
            }
        }))
        .expect("test reference feature identity must deserialize");
        ReferenceStream {
            feature_id: "reference_market_direction".to_string(),
            feature_identity,
            source: ReferenceSource::LocalFile {
                path: "reference.csv".to_string(),
                event_time_column: "event_timestamp".to_string(),
                available_time_column: "available_timestamp".to_string(),
            },
            connector_id: "local_file_rust_v1".to_string(),
            availability_identity,
            calendar_id: "XKRX".to_string(),
            timezone: "Asia/Seoul".to_string(),
            bar_spec: BarSpec {
                aggregation: "time".to_string(),
                step: 1,
                unit: "day".to_string(),
                price_type: "last".to_string(),
                partial_final_bar_policy: "omit".to_string(),
            },
            event_time_field: "event_timestamp".to_string(),
            available_time_field: "available_timestamp".to_string(),
            source_row_id_field: "source_row_id".to_string(),
            table: "reference_market_direction".to_string(),
            session_window_table: "XKRX".to_string(),
            request_coverage: None,
        }
    }

    fn reference_rows() -> DataFrame {
        let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
        let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
        let second_event = parse_utc_nanos("2024-03-08T14:29:59Z").unwrap();
        let second_available = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let third_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
        let third_available = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
        DataFrame::new(
            3,
            vec![
                Series::new("feature_id".into(), vec!["reference_market_direction"; 3]).into(),
                Series::new("symbol".into(), vec!["KOSPI"; 3]).into(),
                Series::new("value".into(), vec![-1.0, 99.0, 1.0]).into(),
                timestamp_column("event_timestamp", &[first_event, second_event, third_event]),
                timestamp_column(
                    "available_timestamp",
                    &[first_available, second_available, third_available],
                ),
                Series::new(
                    "source_session_label".into(),
                    vec!["2024-03-08", "2024-03-08", "2024-03-11"],
                )
                .into(),
                Series::new(
                    "source_row_id".into(),
                    vec!["kospi-1", "kospi-2", "kospi-3"],
                )
                .into(),
            ],
        )
        .unwrap()
    }

    fn eligibility_rows() -> DataFrame {
        let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
        let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
        let third_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
        let third_available = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
        DataFrame::new(
            2,
            vec![
                Series::new("feature_id".into(), vec!["reference_market_direction"; 2]).into(),
                Series::new("source_row_id".into(), vec!["kospi-1", "kospi-3"]).into(),
                Series::new(
                    "source_session_label".into(),
                    vec!["2024-03-08", "2024-03-11"],
                )
                .into(),
                Series::new(
                    "destination_session_label".into(),
                    vec![Some("2024-03-08"), Some("2024-03-11")],
                )
                .into(),
                optional_timestamp_column(
                    "order_cutoff_timestamp",
                    &[
                        Some(first_open - 1_000_000_000),
                        Some(second_open - 1_000_000_000),
                    ],
                ),
                optional_timestamp_column(
                    "destination_open_timestamp",
                    &[Some(first_open), Some(second_open)],
                ),
                timestamp_column("selected_event_timestamp", &[first_event, third_event]),
                timestamp_column(
                    "selected_available_timestamp",
                    &[first_available, third_available],
                ),
                Series::new("eligible".into(), vec![true, false]).into(),
                Series::new(
                    "reason".into(),
                    vec!["eligible_available_by_cutoff", "available_after_cutoff"],
                )
                .into(),
            ],
        )
        .unwrap()
    }

    fn reference_execution_timeline() -> DataFrame {
        DataFrame::new(
            3,
            vec![
                Series::new(
                    "Time".into(),
                    vec![
                        "2024-03-08T14:30:00Z",
                        "2024-03-08T14:31:00Z",
                        "2024-03-11T13:30:00Z",
                    ],
                )
                .into(),
                Series::new(
                    "session_label".into(),
                    vec!["2024-03-08", "2024-03-08", "2024-03-11"],
                )
                .into(),
            ],
        )
        .unwrap()
    }

    fn reference_destination_sessions() -> Vec<MarketDataSessionWindowV2> {
        vec![
            MarketDataSessionWindowV2 {
                session_label: "2024-03-08".to_string(),
                open_timestamp: "2024-03-08T14:30:00Z".to_string(),
                close_timestamp: "2024-03-08T21:00:00Z".to_string(),
            },
            MarketDataSessionWindowV2 {
                session_label: "2024-03-11".to_string(),
                open_timestamp: "2024-03-11T13:30:00Z".to_string(),
                close_timestamp: "2024-03-11T20:00:00Z".to_string(),
            },
        ]
    }

    fn execution_frame(symbols: &[&str], events: &[i64], available: &[i64]) -> DataFrame {
        let height = symbols.len();
        DataFrame::new(
            height,
            vec![
                Series::new("symbol".into(), symbols).into(),
                Series::new("session_label".into(), vec!["2024-03-08"; height]).into(),
                timestamp_column("event_timestamp", events),
                timestamp_column("available_timestamp", available),
                Series::new("open".into(), vec![100.0; height]).into(),
                Series::new("high".into(), vec![101.0; height]).into(),
                Series::new("low".into(), vec![99.0; height]).into(),
                Series::new("close".into(), vec![100.5; height]).into(),
                Series::new("volume".into(), vec![10.0; height]).into(),
            ],
        )
        .unwrap()
    }

    fn session_window() -> Vec<MarketDataSessionWindowV2> {
        vec![MarketDataSessionWindowV2 {
            session_label: "2024-03-08".to_string(),
            open_timestamp: "2024-03-08T14:30:00Z".to_string(),
            close_timestamp: "2024-03-08T21:00:00Z".to_string(),
        }]
    }

    #[test]
    fn execution_coverage_keeps_compact_metadata_and_exact_source_selection() {
        let base = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let events = (0..8)
            .flat_map(|i| [base + i * 60_000_000_000; 2])
            .collect::<Vec<_>>();
        let available = events
            .iter()
            .map(|value| value + 60_000_000_000)
            .collect::<Vec<_>>();
        let symbols = (0..8).flat_map(|_| ["BBB", "AAA"]).collect::<Vec<_>>();
        let ids = (0..8)
            .flat_map(|i| [format!("BBB-{i}"), format!("AAA-{i}")])
            .collect::<Vec<_>>();
        let mut source = execution_frame(&symbols, &events, &available);
        source
            .with_column(Series::new("source_row_id".into(), ids).into())
            .unwrap();
        let times = (0..8)
            .map(|i| format_timestamp(base + i * 60_000_000_000).unwrap())
            .collect::<Vec<_>>();
        let timeline = DataFrame::new(
            8,
            vec![
                Series::new("Time".into(), times).into(),
                Series::new("session_label".into(), vec!["2024-03-08"; 8]).into(),
            ],
        )
        .unwrap();
        let facts = build_execution_coverage_facts(
            &source,
            &timeline,
            &["AAA".into(), "BBB".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .unwrap();
        let stored = facts.source_columns.as_ref().unwrap();
        for (original_name, column) in [
            ("source_row_id", &stored.row_ids),
            ("event_timestamp", &stored.events),
            ("available_timestamp", &stored.available),
        ] {
            assert!(
                std::ptr::eq(
                    source
                        .column(original_name)
                        .unwrap()
                        .as_materialized_series()
                        .chunks()[0]
                        .as_ref(),
                    column.as_materialized_series().chunks()[0].as_ref()
                ),
                "coverage copied an immutable source buffer"
            );
        }
        let records = facts.materialize().unwrap();
        assert_eq!(records.len(), 8);
        for (i, record) in records.iter().enumerate() {
            assert_eq!(
                record.selected_source_row_id.as_deref(),
                Some(format!("AAA-{i}").as_str())
            );
            assert_eq!(
                record.selected_event_timestamp.as_deref(),
                Some(
                    format_timestamp(base + i as i64 * 60_000_000_000)
                        .unwrap()
                        .as_str()
                )
            );
            assert_eq!(
                record.selected_available_timestamp.as_deref(),
                Some(
                    format_timestamp(base + (i as i64 + 1) * 60_000_000_000)
                        .unwrap()
                        .as_str()
                )
            );
            assert_eq!(
                record.destination_open_timestamp.as_deref(),
                Some("2024-03-08T14:30:00Z")
            );
            assert_eq!(record.projection_status, "usable");
            assert_eq!(record.expectation_status, "unknown");
        }
        let mut null_id_source = source.clone();
        let ids = (0..source.height())
            .map(|i| if i == 0 { None } else { Some("present") })
            .collect::<Vec<_>>();
        null_id_source
            .with_column(Series::new("source_row_id".into(), ids).into())
            .unwrap();
        let error = build_execution_coverage_facts(
            &null_id_source,
            &timeline,
            &["AAA".into(), "BBB".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .err()
        .unwrap();
        assert_eq!(error, "source_row_id contains null");
        let mut null_time_source = source.clone();
        let values = available
            .iter()
            .enumerate()
            .map(|(i, value)| if i == 0 { None } else { Some(*value) })
            .collect::<Vec<_>>();
        let times = Series::new("available_timestamp".into(), values)
            .cast(&DataType::Datetime(
                TimeUnit::Nanoseconds,
                Some(TimeZone::UTC),
            ))
            .unwrap();
        null_time_source.with_column(times.into()).unwrap();
        let error = build_execution_coverage_facts(
            &null_time_source,
            &timeline,
            &["AAA".into(), "BBB".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .err()
        .unwrap();
        assert_eq!(error, "available_timestamp contains null");
        let mut missing_timeline = timeline.clone();
        missing_timeline
            .with_column(Series::new("Time".into(), vec!["absent"; 8]).into())
            .unwrap();
        let error = build_execution_coverage_facts(
            &source,
            &missing_timeline,
            &["AAA".into(), "BBB".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .err()
        .unwrap();
        assert!(error.contains("execution coverage row is missing"));
        let mut noncanonical = timeline.clone();
        noncanonical
            .with_column(
                Series::new("Time".into(), vec!["2024-03-08T14:30:00.000000000Z"; 8]).into(),
            )
            .unwrap();
        let error = build_execution_coverage_facts(
            &source,
            &noncanonical,
            &["AAA".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .err()
        .unwrap();
        assert_eq!(
            error,
            "v3 runtime execution coverage row is missing: 2024-03-08T14:30:00.000000000Z"
        );
        // Duplicate keys across chunks retain the last selected symbol row.
        let mut chunked = source.clone();
        chunked.vstack_mut(&source).unwrap();
        let mut session_stream = execution_stream(BarTimestampConventionV1::BarClose);
        session_stream.row_key_kind = MarketDataIndexKind::SessionLabel;
        let session_timeline = DataFrame::new(
            1,
            vec![
                Series::new("Time".into(), ["2024-03-08"]).into(),
                Series::new("session_label".into(), ["2024-03-08"]).into(),
            ],
        )
        .unwrap();
        let selected = build_execution_coverage_facts(
            &chunked,
            &session_timeline,
            &["AAA".into(), "BBB".into()],
            &session_stream,
            &session_window(),
        )
        .unwrap();
        assert_eq!(selected.source_rows, vec![31]);
        assert_eq!(
            selected.materialize().unwrap()[0]
                .selected_source_row_id
                .as_deref(),
            Some("AAA-7")
        );
        let selected = build_execution_coverage_facts(
            &chunked,
            &timeline,
            &["AAA".into(), "BBB".into()],
            &execution_stream(BarTimestampConventionV1::BarClose),
            &session_window(),
        )
        .unwrap();
        assert_eq!(
            selected.source_rows,
            (0..8).map(|i| 17 + 2 * i).collect::<Vec<_>>()
        );
        assert!(
            facts.resident_row_metadata_bytes() <= 512 + 32 * records.len(),
            "coverage retained a full owned record for every row"
        );
    }

    #[test]
    fn source_reference_keys_reuse_original_ids_and_keep_feature_identity() {
        let feature = "first_feature".to_string();
        let other_feature = "second_feature".to_string();
        let row_id = "same_provider_row_123".to_string();
        let key = reference_source_key(&feature, &row_id);
        assert_eq!(key.0.as_ptr(), feature.as_ptr(), "feature id cloned");
        assert_eq!(key.1.as_ptr(), row_id.as_ptr(), "source row id cloned");
        let other_key = reference_source_key(&other_feature, &row_id);
        let rows = HashMap::from([(key, 10), (other_key, 20)]);
        assert_eq!(rows.len(), 2);
        assert_eq!(
            rows.get(&reference_source_key(&feature, &row_id)),
            Some(&10)
        );
        assert_eq!(
            rows.get(&reference_source_key(&other_feature, &row_id)),
            Some(&20)
        );
        assert!(!rows.contains_key(&reference_source_key(&feature, "absent")));
    }

    #[test]
    fn reference_native_columns_preserve_null_type_and_canonical_clock_contracts() {
        let ticks = [i64::MIN, -1, 0, 1, i64::MAX];
        let mut clocks = DataFrame::new(3, vec![timestamp_column("clock", &ticks[..3])]).unwrap();
        clocks
            .vstack_mut(&DataFrame::new(2, vec![timestamp_column("clock", &ticks[3..])]).unwrap())
            .unwrap();
        let native = reference_timestamp_column(&clocks, "clock").unwrap();
        assert!(native.as_materialized_series().chunks().len() > 1);
        let actual = native
            .i64()
            .unwrap()
            .iter()
            .flatten()
            .map(|ns| format_timestamp(ns).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(actual, timestamp_strings(&clocks, "clock").unwrap());
        let nullable = Series::new("clock".into(), [Some(0i64), None])
            .cast(&DataType::Datetime(TimeUnit::Nanoseconds, None))
            .unwrap();
        let nullable = DataFrame::new(2, vec![nullable.into()]).unwrap();
        assert_eq!(
            reference_timestamp_column(&nullable, "clock").unwrap_err(),
            timestamp_strings(&nullable, "clock").unwrap_err()
        );
        let wrong_unit = Series::new("clock".into(), [0i64])
            .cast(&DataType::Datetime(TimeUnit::Milliseconds, None))
            .unwrap();
        let wrong_unit = DataFrame::new(1, vec![wrong_unit.into()]).unwrap();
        assert_eq!(
            reference_timestamp_column(&wrong_unit, "clock").unwrap_err(),
            timestamp_strings(&wrong_unit, "clock").unwrap_err()
        );
        let numeric = df!("id" => &[1i64, 2]).unwrap();
        let view = reference_string_column(&numeric, "id").unwrap();
        assert_eq!(
            view.str().unwrap().iter().flatten().collect::<Vec<_>>(),
            string_values(&numeric, "id").unwrap()
        );
        let nullable = df!("id" => &[Some("ok"), None]).unwrap();
        assert_eq!(
            reference_string_column(&nullable, "id").unwrap_err(),
            string_values(&nullable, "id").unwrap_err()
        );
    }

    #[test]
    fn reference_evidence_does_not_retain_decoded_timestamp_history() {
        // The raw index needs two native clocks, one source position and a borrowed
        // session. It must not also carry two timestamp string owners per row.
        assert!(
            std::mem::size_of::<ReferenceEvidence>() <= 48,
            "raw reference evidence still retains decoded timestamp history: {} bytes/row",
            std::mem::size_of::<ReferenceEvidence>()
        );
    }

    #[test]
    fn reference_metadata_shares_source_columns_and_validates_time() {
        let frame = reference_rows();
        let sessions = reference_string_column(&frame, "source_session_label").unwrap();
        let events = reference_timestamp_column(&frame, "event_timestamp").unwrap();
        let available = reference_timestamp_column(&frame, "available_timestamp").unwrap();
        let session = sessions.str().unwrap().get(0).unwrap();
        let evidence = reference_evidence_from_columns(
            0,
            session,
            events.i64().unwrap().get(0).unwrap(),
            available.i64().unwrap().get(0).unwrap(),
        );
        assert_eq!(evidence.source_index, 0);
        assert_eq!(
            format_timestamp(evidence.event_ns).unwrap(),
            timestamp_strings(&frame, "event_timestamp").unwrap()[0]
        );
        assert_eq!(
            format_timestamp(evidence.available_ns).unwrap(),
            timestamp_strings(&frame, "available_timestamp").unwrap()[0]
        );
        assert_eq!(
            evidence.source_session_label.as_ptr(),
            frame
                .column("source_session_label")
                .unwrap()
                .str()
                .unwrap()
                .get(0)
                .unwrap()
                .as_ptr(),
            "session history cloned"
        );
        let physical = frame
            .column("event_timestamp")
            .unwrap()
            .cast(&DataType::Int64)
            .unwrap();
        assert_eq!(
            events.i64().unwrap().cont_slice().unwrap().as_ptr(),
            physical.i64().unwrap().cont_slice().unwrap().as_ptr(),
            "native clock buffer copied"
        );
        for name in ["feature_id", "source_row_id", "source_session_label"] {
            let view = reference_string_column(&frame, name).unwrap();
            assert!(
                std::ptr::eq(
                    view.as_materialized_series().chunks()[0].as_ref(),
                    frame
                        .column(name)
                        .unwrap()
                        .as_materialized_series()
                        .chunks()[0]
                        .as_ref()
                ),
                "{name} copied its source buffer"
            );
        }
        let invalid = df!("event_timestamp" => &["bad"]).unwrap();
        assert_eq!(
            reference_timestamp_column(&invalid, "event_timestamp").unwrap_err(),
            timestamp_strings(&invalid, "event_timestamp").unwrap_err()
        );
    }

    fn compact_reference_fixture(rows: &[(&str, &str, i64, i64)]) -> DataFrame {
        df!("id" => rows.iter().map(|row| row.0).collect::<Vec<_>>(),
            "session" => rows.iter().map(|row| row.1).collect::<Vec<_>>(),
            "event" => rows.iter().map(|row| row.2).collect::<Vec<_>>(),
            "available" => rows.iter().map(|row| row.3).collect::<Vec<_>>())
        .unwrap()
    }

    fn compact_reference_index<'a>(
        feature: &'a str,
        frame: &'a DataFrame,
    ) -> ReferenceRowIndex<'a> {
        let mut rows = ReferenceRowIndex::new_with_position_budget(
            feature,
            frame.column("id").unwrap().str().unwrap(),
            frame.column("session").unwrap().str().unwrap(),
            frame.column("event").unwrap().i64().unwrap(),
            frame.column("available").unwrap().i64().unwrap(),
            usize::MAX,
        )
        .unwrap();
        for (index, id) in rows.source_ids.iter().flatten().enumerate() {
            assert!(rows.positions.insert(id, index).is_none());
        }
        rows
    }

    #[test]
    fn source_projection_shares_session_keys_and_preserves_cutoff_selection() {
        let fixture = compact_reference_fixture(&[
            ("z", "day1", 10, 20),
            ("a", "day1", 10, 20),
            ("future", "day1", 30, 40),
            ("other", "day2", 50, 60),
        ]);
        let raw_rows = compact_reference_index("reference", &fixture);
        assert_eq!(std::mem::size_of_val(raw_rows.iter().next().unwrap().1),
            std::mem::size_of::<usize>(),
            "raw index must retain only the row position; clocks and session belong to shared columns");
        let sessions = build_reference_session_index(&raw_rows);
        assert_eq!(sessions.len(), 2);
        assert_eq!(sessions.get("day1").unwrap().len(), 3);
        for (session, indices) in &sessions {
            assert!(
                raw_rows
                    .sessions
                    .iter()
                    .flatten()
                    .any(|value| session.as_ptr() == value.as_ptr()),
                "session index cloned session label"
            );
            for index in indices {
                let key = raw_rows.key(*index).unwrap();
                let evidence = raw_rows.evidence(*index).unwrap();
                let original_key = raw_rows.positions.get_key_value(key.1).unwrap().0;
                assert_eq!(*session, evidence.source_session_label);
                assert_eq!(
                    key.1.as_ptr(),
                    original_key.as_ptr(),
                    "session index cloned source row id"
                );
            }
        }
        let keys = sessions.get("day1").unwrap();
        let mut observer = NoopProjectionOperationObserver;
        let (selected, _, eligible) = select_reference_evidence_with_observer(
            keys.iter().copied(),
            &raw_rows,
            Some(20),
            &mut observer,
        )
        .unwrap();
        assert_eq!(selected.1, "a");
        assert!(eligible);
        let (selected, _, eligible) = select_reference_evidence_with_observer(
            keys.iter().copied(),
            &raw_rows,
            Some(19),
            &mut observer,
        )
        .unwrap();
        assert_eq!(selected.1, "future");
        assert!(!eligible);
        let (selected, _, eligible) = select_reference_evidence_with_observer(
            keys.iter().rev().copied(),
            &raw_rows,
            Some(20),
            &mut observer,
        )
        .unwrap();
        assert_eq!(selected.1, "a");
        assert!(eligible);
    }

    #[test]
    fn compact_reference_lookup_is_feature_bound_and_supports_chunked_native_columns() {
        let mut fixture = compact_reference_fixture(&[("same-id", "day1", -1, 0)]);
        fixture
            .vstack_mut(&compact_reference_fixture(&[("later", "day2", 10, 20)]))
            .unwrap();
        let rows = compact_reference_index("first", &fixture);
        assert!(rows.get(&("second", "same-id")).unwrap().is_none());
        assert!(rows.get(&("first", "missing")).unwrap().is_none());
        let first = rows.get(&("first", "same-id")).unwrap().unwrap();
        assert_eq!(
            (first.source_index, first.event_ns, first.available_ns),
            (0, -1, 0)
        );
        let later = rows.get(&("first", "later")).unwrap().unwrap();
        assert_eq!(
            (later.source_index, later.event_ns, later.available_ns),
            (1, 10, 20)
        );
        assert_eq!(
            later.source_session_label.as_ptr(),
            fixture
                .column("session")
                .unwrap()
                .str()
                .unwrap()
                .get(1)
                .unwrap()
                .as_ptr()
        );
        assert_eq!(rows.positions.len(), 2);
    }

    #[test]
    fn shared_disk_reference_selection_matches_strict_and_asof_cutoffs() {
        let fixture = compact_reference_fixture(&[
            ("z", "day1", -10, -5),
            ("a", "day1", -10, -5),
            ("future", "day1", 10, 20),
            ("é", "day2", 10, 20),
            ("中", "day2", 10, 20),
            ("older", "day2", 9, 20),
        ]);
        let memory = compact_reference_index("reference", &fixture);
        let mut disk = ReferenceRowIndex::new_with_position_budget(
            "reference",
            fixture.column("id").unwrap().str().unwrap(),
            fixture.column("session").unwrap().str().unwrap(),
            fixture.column("event").unwrap().i64().unwrap(),
            fixture.column("available").unwrap().i64().unwrap(),
            0,
        )
        .unwrap();
        for (i, id) in disk.source_ids.iter().flatten().enumerate() {
            assert!(!disk.insert_position(id, i).unwrap());
        }
        disk.finish_positions().unwrap();
        let sessions = build_reference_session_index(&memory);
        for session in ["day1", "day2"] {
            for cutoff in [None, Some(-6), Some(-5), Some(19), Some(20), Some(i64::MAX)] {
                let expected = select_reference_evidence_with_observer(
                    sessions[session].iter().copied(),
                    &memory,
                    cutoff,
                    &mut NoopProjectionOperationObserver,
                )
                .unwrap();
                let actual = disk.select_disk_session(session, cutoff).unwrap().unwrap();
                assert_eq!(
                    (actual.0, actual.1.source_index, actual.2),
                    (expected.0, expected.1.source_index, expected.2)
                );
            }
        }
        assert!(disk
            .select_disk_session("missing", Some(0))
            .unwrap()
            .is_none());
        let sorted = build_asof_reference_index(&memory);
        for cutoff in [-20, -5, 19, 20, i64::MAX] {
            assert_eq!(
                disk.select_disk_asof(cutoff)
                    .unwrap()
                    .map(|r| r.source_index),
                select_asof_reference_evidence(&sorted, cutoff).map(|r| r.source_index)
            );
        }
    }

    #[test]
    fn disk_reference_positions_preserve_feature_binding_duplicates_and_errors() {
        let fixture =
            compact_reference_fixture(&[("same", "day1", -1, 0), ("é中", "day2", 10, 20)]);
        let mut rows = ReferenceRowIndex::new_with_position_budget(
            "feature",
            fixture.column("id").unwrap().str().unwrap(),
            fixture.column("session").unwrap().str().unwrap(),
            fixture.column("event").unwrap().i64().unwrap(),
            fixture.column("available").unwrap().i64().unwrap(),
            0,
        )
        .unwrap();
        assert!(rows.positions.is_empty());
        assert!(!rows.insert_position("same", 0).unwrap());
        assert!(!rows.insert_position("é中", 1).unwrap());
        assert!(rows.insert_position("same", 1).unwrap());
        rows.finish_positions().unwrap();
        assert_eq!(rows.position(&("feature", "same")).unwrap(), Some(0));
        assert_eq!(rows.position(&("feature", "é中")).unwrap(), Some(1));
        assert_eq!(rows.position(&("other", "same")).unwrap(), None);
        assert_eq!(rows.position(&("feature", "missing")).unwrap(), None);
        let evidence = rows.get(&("feature", "é中")).unwrap().unwrap();
        assert_eq!(
            (
                evidence.source_index,
                evidence.event_ns,
                evidence.available_ns
            ),
            (1, 10, 20)
        );
        let path = rows.disk_positions.as_ref().unwrap().path();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE positions")
            .unwrap();
        assert!(rows
            .position(&("feature", "same"))
            .unwrap_err()
            .contains("reference position disk index failed"));
        drop(rows);
        assert!(!path.exists());
    }

    #[test]
    fn bounded_asof_disk_index_matches_memory_cutoffs_ties_and_cleanup() {
        let fixture = compact_reference_fixture(&[
            ("z", "day", -10, -5),
            ("a", "day", -10, -5),
            ("older-event", "day", -11, -5),
            ("future", "day", 100, 101),
            ("unicode-中", "day", 10, 20),
            ("unicode-é", "day", 10, 20),
        ]);
        let rows = compact_reference_index("reference", &fixture);
        let memory = BoundedAsOfIndex::build(&rows, usize::MAX).unwrap();
        let disk = BoundedAsOfIndex::build(&rows, 0).unwrap();
        let path = disk.disk_path().unwrap().to_path_buf();
        assert!(path.exists());
        for cutoff in [-20, -6, -5, 0, 19, 20, 100, 101, i64::MAX] {
            let expected = memory.select(&rows, cutoff).unwrap();
            let actual = disk.select(&rows, cutoff).unwrap();
            assert_eq!(
                actual
                    .as_ref()
                    .map(|r| (r.source_id, r.source_index, r.event_ns, r.available_ns)),
                expected.as_ref().map(|r| (
                    r.source_id,
                    r.source_index,
                    r.event_ns,
                    r.available_ns
                ))
            );
        }
        assert_eq!(disk.select(&rows, -5).unwrap().unwrap().source_id, "a");
        assert_eq!(disk.disk_cache_settings(), Some((-2048, 1, 0)));
        drop(disk);
        assert!(!path.exists(), "disk index lease did not clean up");
    }

    #[test]
    fn bounded_asof_budget_boundary_and_disk_error_never_fall_back() {
        let fixture = compact_reference_fixture(&[("one", "day", 1, 2)]);
        let rows = compact_reference_index("reference", &fixture);
        let boundary = std::mem::size_of::<IndexedReferenceEvidence>();
        assert!(matches!(
            BoundedAsOfIndex::build(&rows, boundary).unwrap(),
            BoundedAsOfIndex::Memory(_)
        ));
        let disk = BoundedAsOfIndex::build(&rows, boundary - 1).unwrap();
        let path = disk.disk_path().unwrap();
        rusqlite::Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TABLE refs")
            .unwrap();
        assert!(disk
            .select(&rows, 2)
            .unwrap_err()
            .contains("runtime as-of disk index failed"));
        drop(disk);
        assert!(!path.exists());
    }

    #[test]
    fn source_projection_shares_sort_evidence_and_preserves_tie_order() {
        let fixture = compact_reference_fixture(&[
            (
                "z",
                "2024-03-08",
                parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
            ),
            (
                "a",
                "2024-03-08",
                parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
            ),
            (
                "future",
                "2024-03-08",
                parse_utc_nanos("2024-03-08T14:32:00Z").unwrap(),
                parse_utc_nanos("2024-03-08T14:33:00Z").unwrap(),
            ),
        ]);
        let raw_rows = compact_reference_index("reference", &fixture);
        let indexed = build_asof_reference_index(&raw_rows);
        assert_eq!(
            indexed
                .iter()
                .map(|item| item.source_id)
                .collect::<Vec<_>>(),
            vec!["z", "a", "future"]
        );
        let cutoff = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
        assert_eq!(
            select_asof_reference_evidence(&indexed, cutoff)
                .unwrap()
                .source_id,
            "a"
        );
        assert!(select_asof_reference_evidence(&indexed, cutoff - 1).is_none());
        assert!(std::mem::size_of::<IndexedReferenceEvidence>() <= 40);
        for item in indexed {
            let key = raw_rows.key(item.source_index).unwrap();
            let original = raw_rows.evidence(item.source_index).unwrap();
            assert_eq!(
                item.source_id.as_ptr(),
                key.1.as_ptr(),
                "sort index cloned source row id"
            );
            assert_eq!(item.event_ns, original.event_ns);
            assert_eq!(item.available_ns, original.available_ns);
        }
    }

    #[test]
    fn validated_replay_batches_do_not_accumulate_unbounded_heap_frames() {
        let spec = TableSpec {
        source_derivation_input: None,
        stock_price_basis_policy: None,
            table_id: "wide_numeric_source".into(),
            role: "reference_rows".into(),
            transport: "parquet".into(),
            path: "unused.parquet".into(),
            row_count: 20 * 8192,
            ordered_fields: vec![],
            logical_rows_hash_algorithm: "test".into(),
            logical_rows_hash: "test".into(),
        };
        let schema = Arc::new(arrow_schema::Schema::new(
            (0..64)
                .map(|i| {
                    arrow_schema::Field::new(format!("value_{i}"), ArrowDataType::Float64, false)
                })
                .collect::<Vec<_>>(),
        ));
        let mut collector =
            RuntimeReplayFrameCollector::new(BTreeSet::from([spec.table_id.clone()]));
        for number in 0..20 {
            let array: arrow_array::ArrayRef =
                Arc::new(Float64Array::from(vec![number as f64; 8192]));
            let batch = RecordBatch::try_new(schema.clone(), vec![array; 64]).unwrap();
            collector.consume_validated_batch(&spec, &batch).unwrap();
            let heap_bytes = collector
                .frames
                .values()
                .map(DataFrame::estimated_size)
                .sum::<usize>();
            assert!(
                heap_bytes <= 64 * 1024 * 1024,
                "validated batches accumulate full heap history: {heap_bytes} bytes"
            );
        }
        let frame = collector.take(&spec.table_id).unwrap();
        assert_eq!(frame.height(), spec.row_count);
        assert_eq!(
            frame.column("value_0").unwrap().f64().unwrap().get(0),
            Some(0.0)
        );
        assert_eq!(
            frame
                .column("value_63")
                .unwrap()
                .f64()
                .unwrap()
                .get(spec.row_count - 1),
            Some(19.0)
        );
    }

    #[test]
    fn mapped_replay_transport_preserves_bits_nulls_clocks_order_and_cleanup() {
        let mut collector = RuntimeReplayFrameCollector::new(BTreeSet::from(["mixed".into()]));
        collector.retained_byte_budget = 0;
        let nan = f64::from_bits(0x7ff8_0000_0000_0042);
        let expected = DataFrame::new(
            3,
            vec![
                Series::new("number".into(), [Some(-0.0), Some(nan), None]).into(),
                Series::new(
                    "text".into(),
                    [Some("第一個長來源識別包含真實UTF8文字"), None, Some("last")],
                )
                .into(),
                timestamp_column("clock", &[-1, 1, 123_456_789]),
                Series::new("flag".into(), [Some(true), None, Some(false)]).into(),
            ],
        )
        .unwrap();
        collector
            .retain_validated_frame("mixed", expected.clone())
            .unwrap();
        assert!(collector.frames.is_empty());
        let path = collector.spill_files["mixed"][0].clone();
        let actual = collector.take("mixed").unwrap();
        assert_eq!(actual.schema(), expected.schema());
        assert_eq!(
            string_values(
                &actual.fill_null(FillNullStrategy::Forward(None)).unwrap(),
                "text"
            )
            .unwrap(),
            vec![
                "第一個長來源識別包含真實UTF8文字",
                "第一個長來源識別包含真實UTF8文字",
                "last"
            ]
        );
        assert_eq!(actual.column("text").unwrap().str().unwrap().get(1), None);
        let values = actual.column("number").unwrap().f64().unwrap();
        assert_eq!(values.get(0).unwrap().to_bits(), (-0.0f64).to_bits());
        assert_eq!(values.get(1).unwrap().to_bits(), nan.to_bits());
        assert_eq!(values.get(2), None);
        assert_eq!(
            actual
                .column("flag")
                .unwrap()
                .bool()
                .unwrap()
                .iter()
                .collect::<Vec<_>>(),
            vec![Some(true), None, Some(false)]
        );
        assert_eq!(
            reference_timestamp_column(&actual, "clock")
                .unwrap()
                .i64()
                .unwrap()
                .iter()
                .flatten()
                .collect::<Vec<_>>(),
            vec![-1, 1, 123_456_789]
        );
        assert!(path.exists());
        drop(actual);
        drop(collector);
        assert!(!path.exists(), "source scratch survived its final owner");
    }

    #[test]
    fn timestamp_columns_are_rendered_as_canonical_utc_rfc3339() {
        let nanos = parse_utc_nanos("2024-03-08T14:30:00.123456789Z").unwrap();
        let frame = DataFrame::new(1, vec![timestamp_column("event_timestamp", &[nanos])]).unwrap();

        assert_eq!(
            timestamp_strings(&frame, "event_timestamp").unwrap(),
            vec!["2024-03-08T14:30:00.123456789Z"]
        );
    }

    #[test]
    fn r2_sparse_prehistory_keeps_unavailable_and_finance_complete() {
        let before = parse_utc_nanos("2024-03-07T21:00:00Z").unwrap();
        let current = parse_utc_nanos("2024-03-08T21:00:00Z").unwrap();
        let mut source = execution_frame(&["AAA", "AAA", "BBB"], &[before, current, current], &[before, current, current]);
        source.with_column(Series::new("session_label".into(), &["2024-03-07", "2024-03-08", "2024-03-08"]).into()).unwrap();
        let symbols = vec!["AAA".into(), "BBB".into()];
        let mut stream = execution_stream(BarTimestampConventionV1::BarClose);
        stream.bar_spec.unit = ContractBarUnitV1::Day;
        stream.row_key_kind = MarketDataIndexKind::SessionLabel;
        let mut sessions = session_window();
        sessions.insert(0, MarketDataSessionWindowV2 {session_label:"2024-03-07".into(),open_timestamp:"2024-03-07T14:30:00Z".into(),close_timestamp:"2024-03-07T21:00:00Z".into()});
        assert!(build_execution_frames(&source, &symbols, &stream, &sessions).is_err());
        let (_, timeline, tables) = build_execution_frames_controlled(&source, &symbols, &stream, &sessions, None, None, Some("2024-03-08")).unwrap();
        assert_eq!(timeline.height(), 2);
        let b = tables["close"].column("BBB").unwrap().f64().unwrap();
        assert!(b.get(0).unwrap().is_nan()); assert_eq!(b.get(1), Some(100.5));
        let disk = disk_execution_order(source.column("symbol").unwrap().str().unwrap(), source.column("session_label").unwrap().str().unwrap(), reference_timestamp_column(&source,"event_timestamp").unwrap().i64().unwrap(), &symbols, true, None, Some("2024-03-08")).unwrap();
        assert_eq!(disk["BBB"].as_slice(), &[usize::MAX, 2]);
        let missing_finance=source.slice(0,2);
        assert!(build_execution_frames_controlled(&missing_finance,&symbols,&stream,&sessions,None,None,Some("2024-03-08")).is_err());
        assert!(disk_execution_order(missing_finance.column("symbol").unwrap().str().unwrap(),missing_finance.column("session_label").unwrap().str().unwrap(),reference_timestamp_column(&missing_finance,"event_timestamp").unwrap().i64().unwrap(),&symbols,true,None,Some("2024-03-08")).is_err());
    }

    #[test]
    fn execution_wide_tables_share_one_time_buffer_and_preserve_row_identity() {
        let first = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
        let second = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let source = execution_frame(
            &["BBB", "AAA", "AAA", "BBB"],
            &[first, second, first, second],
            &[
                first + 60_000_000_000,
                second + 60_000_000_000,
                first + 60_000_000_000,
                second + 60_000_000_000,
            ],
        );
        let symbols = vec!["AAA".to_string(), "BBB".to_string()];
        let stream = execution_stream(BarTimestampConventionV1::BarOpen);
        let (_, timeline, tables) =
            build_execution_frames(&source, &symbols, &stream, &session_window()).unwrap();
        let expected = vec!["2024-03-08T14:31:00Z", "2024-03-08T14:30:00Z"];
        if let Ok(root) = std::env::var("LO2CIN4BT_EXECUTION_FRAME_BASELINE") {
            let snapshot = |frame: &DataFrame| {
                serde_json::Value::Array(
                frame.columns().iter().map(|column| serde_json::json!({
                    "name": column.name().as_str(), "dtype": format!("{:?}", column.dtype()),
                    "values": (0..frame.height()).map(|row|
                        column.get(row).unwrap().to_string()).collect::<Vec<_>>()
                })).collect())
            };
            let value = serde_json::json!({"timeline": snapshot(&timeline),
                "tables": tables.iter().map(|(name, frame)|
                    (name.to_string(), snapshot(frame))).collect::<BTreeMap<_, _>>()});
            let path = std::path::Path::new(&root).join("original-execution-frames.json");
            if path.exists() {
                let original: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
                assert_eq!(
                    value, original,
                    "all execution frames changed from original builder"
                );
            } else {
                std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
            }
        }
        assert_eq!(string_values(&timeline, "Time").unwrap(), expected);
        let shared_chunk = timeline
            .column("Time")
            .unwrap()
            .as_materialized_series()
            .chunks()[0]
            .as_ref();
        for (name, expected_price) in [
            ("open", 100.0),
            ("high", 101.0),
            ("low", 99.0),
            ("close", 100.5),
            ("volume", 10.0),
        ] {
            let frame = &tables[name];
            assert_eq!(string_values(frame, "Time").unwrap(), expected);
            for symbol in &symbols {
                assert_eq!(
                    float_values(frame, symbol).unwrap(),
                    vec![expected_price; 2]
                );
            }
            let chunk = frame
                .column("Time")
                .unwrap()
                .as_materialized_series()
                .chunks()[0]
                .as_ref();
            assert!(
                std::ptr::eq(shared_chunk, chunk),
                "{name} copied the full Time column"
            );
        }
        let mut duplicate = source.clone();
        duplicate.vstack_mut(&source.slice(0, 1)).unwrap();
        assert!(
            build_execution_frames(&duplicate, &symbols, &stream, &session_window())
                .unwrap_err()
                .contains("duplicate symbol/time")
        );
    }

    #[test]
    fn execution_event_and_equal_available_share_the_declared_endpoint_buffer() {
        let first = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
        let second = first + 60_000_000_000;
        for convention in [
            BarTimestampConventionV1::BarOpen,
            BarTimestampConventionV1::BarClose,
        ] {
            let lag = if convention == BarTimestampConventionV1::BarClose {
                0
            } else {
                60_000_000_000
            };
            let source = execution_frame(
                &["BBB", "AAA", "AAA", "BBB"],
                &[second, first, second, first],
                &[second + lag, first + lag, second + lag, first + lag],
            );
            let (_, timeline, _) = build_execution_frames(
                &source,
                &["AAA".into(), "BBB".into()],
                &execution_stream(convention),
                &session_window(),
            )
            .unwrap();
            let endpoint = if convention == BarTimestampConventionV1::BarOpen {
                "bar_open_timestamp"
            } else {
                "bar_close_timestamp"
            };
            let time = timeline.column("Time").unwrap().str().unwrap();
            let bound = timeline.column(endpoint).unwrap().str().unwrap();
            for row in 0..timeline.height() {
                assert_eq!(time.get(row), bound.get(row));
                assert_eq!(
                    time.get(row).unwrap().as_ptr(),
                    bound.get(row).unwrap().as_ptr(),
                    "declared endpoint copied event strings"
                );
            }
            if lag == 0 {
                let available = timeline
                    .column("available_timestamp")
                    .unwrap()
                    .str()
                    .unwrap();
                for row in 0..timeline.height() {
                    assert_eq!(
                        time.get(row).unwrap().as_ptr(),
                        available.get(row).unwrap().as_ptr(),
                        "equal available clock copied event strings"
                    );
                }
            }
        }
    }

    #[test]
    fn execution_shared_clocks_keep_late_availability_and_session_key_identity() {
        let event = parse_utc_nanos("2024-03-08T14:31:00.123456789Z").unwrap();
        for kind in [
            MarketDataIndexKind::EventTimestamp,
            MarketDataIndexKind::SessionLabel,
        ] {
            let source = execution_frame(
                &["BBB", "AAA"],
                &[event, event],
                &[event + 17_000_000_001, event + 17_000_000_001],
            );
            let mut stream = execution_stream(BarTimestampConventionV1::BarClose);
            stream.row_key_kind = kind;
            let (_, timeline, _) = build_execution_frames(
                &source,
                &["AAA".into(), "BBB".into()],
                &stream,
                &session_window(),
            )
            .unwrap();
            assert_eq!(
                string_values(&timeline, "bar_close_timestamp").unwrap(),
                vec!["2024-03-08T14:31:00.123456789Z"]
            );
            assert_eq!(
                string_values(&timeline, "available_timestamp").unwrap(),
                vec!["2024-03-08T14:31:17.123456790Z"]
            );
            let time = timeline
                .column("Time")
                .unwrap()
                .str()
                .unwrap()
                .get(0)
                .unwrap();
            let shared_name = if kind == MarketDataIndexKind::SessionLabel {
                "session_label"
            } else {
                "bar_close_timestamp"
            };
            let shared = timeline
                .column(shared_name)
                .unwrap()
                .str()
                .unwrap()
                .get(0)
                .unwrap();
            assert_eq!(time, shared);
            assert_eq!(time.as_ptr(), shared.as_ptr());
            let delayed = timeline
                .column("available_timestamp")
                .unwrap()
                .str()
                .unwrap()
                .get(0)
                .unwrap();
            assert_ne!(
                delayed, time,
                "late data availability must not be replaced by the event"
            );
        }
    }

    #[test]
    fn execution_column_views_share_buffers_and_cross_uneven_chunks() {
        let mut strings = Series::new("symbol".into(), ["AAA", "BBB"]);
        strings
            .append(&Series::new("symbol".into(), ["CCC"]))
            .unwrap();
        let mut numbers = Series::new("open".into(), [100.0]);
        numbers
            .append(&Series::new("open".into(), [101.0, 102.0]))
            .unwrap();
        let frame = DataFrame::new(3, vec![strings.into(), numbers.into()]).unwrap();
        let shared = reference_string_column(&frame, "symbol").unwrap();
        let shared = StringChunks::new(shared.str().unwrap());
        let source = frame.column("symbol").unwrap().str().unwrap();
        for i in [2, 0, 1] {
            assert_eq!(shared.at(i), source.get(i).unwrap());
            assert_eq!(shared.at(i).as_ptr(), source.get(i).unwrap().as_ptr());
        }
        let column = execution_float_column(&frame, "open").unwrap();
        let numbers = column.f64().unwrap();
        let source = frame.column("open").unwrap().f64().unwrap();
        assert_eq!(numbers.chunks().len(), source.chunks().len());
        for (original, shared) in source.downcast_iter().zip(numbers.downcast_iter()) {
            assert_eq!(original.values().as_ptr(), shared.values().as_ptr());
        }
        let indexed = NumericChunks::new(
            numbers
                .downcast_iter()
                .map(|chunk| chunk.values().as_slice()),
        );
        assert_eq!(
            [indexed.at(2), indexed.at(0), indexed.at(1)],
            [102.0, 100.0, 101.0]
        );
        for bad in [None, Some(f64::NAN), Some(f64::INFINITY)] {
            let frame = DataFrame::new(
                3,
                vec![Series::new("open".into(), [Some(100.0), Some(101.0), bad]).into()],
            )
            .unwrap();
            assert_eq!(
                execution_float_column(&frame, "open").unwrap_err(),
                float_values(&frame, "open").unwrap_err()
            );
        }
    }

    #[test]
    fn contiguous_execution_prices_share_buffers_and_survive_raw_owner_release() {
        let base = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
        for names in [vec!["AAA"], vec!["BBB", "AAA"]] {
            for chunked_layout in [false, true] {
                let events = names
                    .iter()
                    .flat_map(|_| (0..4).map(|i| base + i * 60_000_000_000))
                    .collect::<Vec<_>>();
                let available = events
                    .iter()
                    .map(|t| t + 60_000_000_000)
                    .collect::<Vec<_>>();
                let row_symbols = names.iter().flat_map(|s| [*s; 4]).collect::<Vec<_>>();
                let mut source = execution_frame(&row_symbols, &events, &available);
                let ids = row_symbols
                    .iter()
                    .enumerate()
                    .map(|(i, s)| format!("{s}-{i}"))
                    .collect::<Vec<_>>();
                source
                    .with_column(Series::new("source_row_id".into(), ids).into())
                    .unwrap();
                for (field, delta) in [
                    ("open", 0.0),
                    ("high", 1.0),
                    ("low", -1.0),
                    ("close", 0.5),
                    ("volume", 10.0),
                ] {
                    let prices = (0..source.height())
                        .map(|i| 100.0 + i as f64 + delta)
                        .collect::<Vec<_>>();
                    source
                        .with_column(Series::new(field.into(), prices).into())
                        .unwrap();
                }
                if chunked_layout {
                    let mut chunked = source.slice(0, 1);
                    chunked.vstack_mut(&source.slice(1, 2)).unwrap();
                    chunked
                        .vstack_mut(&source.slice(3, source.height() - 3))
                        .unwrap();
                    source = chunked;
                }
                let symbols = names
                    .iter()
                    .rev()
                    .map(|s| s.to_string())
                    .collect::<Vec<_>>();
                let stream = execution_stream(BarTimestampConventionV1::BarClose);
                let (_, timeline, tables) =
                    build_execution_frames(&source, &symbols, &stream, &session_window()).unwrap();
                for (field, table) in &tables {
                    let original = source.column(field).unwrap().f64().unwrap();
                    let original_values = original.iter().flatten().collect::<Vec<_>>();
                    let ranges = original
                        .downcast_iter()
                        .map(|chunk| {
                            let values = chunk.values().as_slice();
                            let start = values.as_ptr() as usize;
                            (start, start + std::mem::size_of_val(values))
                        })
                        .collect::<Vec<_>>();
                    for (block, name) in names.iter().enumerate() {
                        let actual = table.column(name).unwrap().f64().unwrap();
                        assert_eq!(
                            actual.iter().flatten().collect::<Vec<_>>(),
                            original_values[block * 4..block * 4 + 4]
                        );
                        for chunk in actual.downcast_iter() {
                            let values = chunk.values().as_slice();
                            let start = values.as_ptr() as usize;
                            let end = start + std::mem::size_of_val(values);
                            assert!(
                                ranges
                                    .iter()
                                    .any(|&(low, high)| low <= start && end <= high),
                                "contiguous price block copied instead of shared"
                            );
                        }
                    }
                }
                let facts = build_execution_coverage_facts(
                    &source,
                    &timeline,
                    &symbols,
                    &stream,
                    &session_window(),
                )
                .unwrap();
                let expected_facts = facts.materialize().unwrap();
                let raw_symbol_owner =
                    Arc::downgrade(&source.column("symbol").unwrap().as_materialized_series().0);
                drop(source);
                assert!(
                    raw_symbol_owner.upgrade().is_none(),
                    "unused raw symbol column survived preparation"
                );
                assert_eq!(
                    facts.materialize().unwrap(),
                    expected_facts,
                    "coverage requires the dropped raw table"
                );
                assert_eq!(
                    float_values(&tables["open"], names[0]).unwrap(),
                    vec![100.0, 101.0, 102.0, 103.0]
                );
            }
        }
    }

    #[test]
    fn execution_frame_chunking_preserves_symbol_prices_and_first_seen_order() {
        let a = parse_utc_nanos("2024-03-08T14:31:00Z").unwrap();
        let b = a + 60_000_000_000;
        let mut frame = execution_frame(
            &["BBB", "AAA", "AAA", "BBB"],
            &[b, a, b, a],
            &[
                b + 60_000_000_000,
                a + 60_000_000_000,
                b + 60_000_000_000,
                a + 60_000_000_000,
            ],
        );
        frame
            .with_column(Series::new("open".into(), [200.0, 100.0, 101.0, 201.0]).into())
            .unwrap();
        let mut chunked = frame.slice(0, 1);
        chunked.vstack_mut(&frame.slice(1, 2)).unwrap();
        chunked.vstack_mut(&frame.slice(3, 1)).unwrap();
        let symbols = vec!["AAA".to_string(), "BBB".to_string()];
        for convention in [
            BarTimestampConventionV1::BarOpen,
            BarTimestampConventionV1::BarClose,
        ] {
            let stream = execution_stream(convention);
            let (_, original_timeline, original_tables) =
                build_execution_frames(&frame, &symbols, &stream, &session_window()).unwrap();
            let (_, timeline, tables) =
                build_execution_frames(&chunked, &symbols, &stream, &session_window()).unwrap();
            for (original, actual) in std::iter::once((&original_timeline, &timeline)).chain(
                original_tables
                    .iter()
                    .map(|(name, original)| (original, &tables[name])),
            ) {
                assert_eq!(original.height(), actual.height());
                assert_eq!(original.width(), actual.width());
                for (old, new) in original.columns().iter().zip(actual.columns()) {
                    assert_eq!(old.name(), new.name());
                    assert_eq!(old.dtype(), new.dtype());
                    for row in 0..original.height() {
                        assert_eq!(old.get(row).unwrap(), new.get(row).unwrap());
                    }
                }
            }
            assert_eq!(
                float_values(&tables["open"], "AAA").unwrap(),
                vec![101.0, 100.0]
            );
            assert_eq!(
                float_values(&tables["open"], "BBB").unwrap(),
                vec![200.0, 201.0]
            );
        }
    }

    #[test]
    fn bar_open_close_does_not_expand_to_the_later_availability_time() {
        let event = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let available = parse_utc_nanos("2024-03-08T14:31:01Z").unwrap();
        let source = execution_frame(&["AAA"], &[event], &[available]);

        let (_, timeline, _) = build_execution_frames(
            &source,
            &["AAA".to_string()],
            &execution_stream(BarTimestampConventionV1::BarOpen),
            &session_window(),
        )
        .unwrap();

        assert_eq!(
            string_values(&timeline, "bar_close_timestamp").unwrap(),
            vec!["2024-03-08T14:31:00Z"]
        );
        assert_eq!(
            string_values(&timeline, "available_timestamp").unwrap(),
            vec!["2024-03-08T14:31:01Z"]
        );
    }

    #[test]
    fn symbols_must_share_identical_event_and_availability_lifecycle() {
        let event = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
        let source = execution_frame(
            &["AAA", "BBB"],
            &[event, event],
            &[
                parse_utc_nanos("2024-03-08T14:31:00Z").unwrap(),
                parse_utc_nanos("2024-03-08T14:31:01Z").unwrap(),
            ],
        );

        assert!(build_execution_frames(
            &source,
            &["AAA".to_string(), "BBB".to_string()],
            &execution_stream(BarTimestampConventionV1::BarOpen),
            &session_window(),
        )
        .unwrap_err()
        .contains("lifecycle"));
    }

    #[test]
    fn sealed_execution_identity_must_exactly_match_the_engine_request() {
        let request = request_execution_stream();
        let sealed = sealed_execution_stream();
        let symbols = vec!["AAA".to_string()];
        assert!(runtime_execution_stream_from_v3(
            ExecutionRequestIdentity {
                stream: &request,
                provider: "fixture",
                symbols: &symbols,
                calendar: "XNYS",
                timezone: "America/New_York",
                session_scope: BarSessionScopeV1::Regular,
                price_basis: BarPriceBasisV1::Raw,
            },
            &sealed,
        )
        .is_ok());

        let mut mismatches = Vec::new();
        let mut changed = sealed.clone();
        changed.session_scope = BarSessionScopeV1::TwentyFourSeven;
        mismatches.push(changed);
        let mut changed = sealed.clone();
        changed.price_basis = BarPriceBasisV1::SplitAdjusted;
        mismatches.push(changed);
        let mut changed = sealed.clone();
        changed.timestamp_semantics.timestamp_convention = BarTimestampConventionV1::BarClose;
        mismatches.push(changed);
        let mut changed = sealed.clone();
        changed.bar_spec.step = 5;
        mismatches.push(changed);
        let mut changed = sealed;
        changed.timezone = "UTC".to_string();
        mismatches.push(changed);

        for mismatch in mismatches {
            assert!(runtime_execution_stream_from_v3(
                ExecutionRequestIdentity {
                    stream: &request,
                    provider: "fixture",
                    symbols: &symbols,
                    calendar: "XNYS",
                    timezone: "America/New_York",
                    session_scope: BarSessionScopeV1::Regular,
                    price_basis: BarPriceBasisV1::Raw,
                },
                &mismatch,
            )
            .unwrap_err()
            .contains("identity"));
        }
    }

    #[test]
    fn reference_projection_recomputes_session_selection_and_never_carries_ineligible_values() {
        let frame = build_reference_frame(
            &reference_rows(),
            &eligibility_rows(),
            &reference_stream(),
            &reference_execution_timeline(),
            &reference_destination_sessions(),
        )
        .unwrap();

        if let Ok(root) = std::env::var("LO2CIN4BT_REFERENCE_NS_BASELINE") {
            let value = serde_json::Value::Array(
                frame
                    .columns()
                    .iter()
                    .map(|column| {
                        serde_json::json!({"name": column.name().as_str(),
                    "dtype": format!("{:?}", column.dtype()),
                    "values": (0..frame.height()).map(|row|
                        column.get(row).unwrap().to_string()).collect::<Vec<_>>()})
                    })
                    .collect(),
            );
            let path = std::path::Path::new(&root).join("original-projected-frame.json");
            if path.exists() {
                let original: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
                assert_eq!(
                    value, original,
                    "reference output changed from original kernel"
                );
            } else {
                std::fs::write(path, serde_json::to_vec_pretty(&value).unwrap()).unwrap();
            }
        }

        let values = frame
            .column("reference_market_direction")
            .unwrap()
            .f64()
            .unwrap()
            .iter()
            .collect::<Vec<_>>();
        assert_eq!(values, vec![Some(-1.0), Some(-1.0), None]);
        assert_eq!(
            bool_values(&frame, "reference_market_direction__eligible").unwrap(),
            vec![true, true, false]
        );
        assert_eq!(
            optional_string_values(&frame, "source_row_id").unwrap(),
            vec![
                Some("kospi-1".to_string()),
                Some("kospi-1".to_string()),
                None
            ]
        );
    }

    #[test]
    fn reference_selection_matches_kernel_available_event_and_row_id_tie_break() {
        let feature = "reference_market_direction";
        let key_b = (feature, "row-b");
        let key_a = (feature, "row-a");
        let key_event = (feature, "row-event");
        let key_available = (feature, "row-available");
        let fixture = compact_reference_fixture(&[
            ("row-b", "2024-03-08", 10, 20),
            ("row-a", "2024-03-08", 10, 20),
            ("row-event", "2024-03-08", 11, 20),
            ("row-available", "2024-03-08", 1, 21),
        ]);
        let raw_rows = compact_reference_index(feature, &fixture);

        let row_id_tie = vec![key_b, key_a];
        let (selected, _, _) =
            select_reference_evidence(&row_id_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, key_a);
        let event_tie = vec![key_b, key_a, key_event];
        let (selected, _, _) = select_reference_evidence(&event_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, key_event);
        let availability_tie = vec![key_b, key_event, key_available];
        let (selected, _, _) =
            select_reference_evidence(&availability_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, key_available);
    }

    #[test]
    fn projection_operation_gate_walks_five_year_two_feature_reference_builders() {
        let trading_sessions = 5 * 252;
        let minutes_per_session = 390;
        let execution_rows = trading_sessions * minutes_per_session;
        let base_open = parse_utc_nanos("2020-01-01T14:30:00Z").unwrap();
        let day_ns = 86_400_000_000_000i64;
        let minute_ns = 60_000_000_000i64;
        let mut session_labels = Vec::with_capacity(trading_sessions);
        let mut session_opens = Vec::with_capacity(trading_sessions);
        let mut timeline_times = Vec::with_capacity(execution_rows);
        let mut timeline_sessions = Vec::with_capacity(execution_rows);
        let mut sessions = Vec::with_capacity(trading_sessions);
        for session in 0..trading_sessions {
            let open_ns = base_open + session as i64 * day_ns;
            let label = format_timestamp(open_ns).unwrap()[..10].to_string();
            session_labels.push(label.clone());
            session_opens.push(open_ns);
            sessions.push(MarketDataSessionWindowV2 {
                session_label: label.clone(),
                open_timestamp: format_timestamp(open_ns).unwrap(),
                close_timestamp: format_timestamp(open_ns + minutes_per_session as i64 * minute_ns)
                    .unwrap(),
            });
            for minute in 0..minutes_per_session {
                timeline_times.push(format_timestamp(open_ns + minute as i64 * minute_ns).unwrap());
                timeline_sessions.push(label.clone());
            }
        }
        let timeline = DataFrame::new(
            execution_rows,
            vec![
                Series::new("Time".into(), timeline_times).into(),
                Series::new("session_label".into(), timeline_sessions).into(),
            ],
        )
        .unwrap();

        let raw_rows_for = |feature_id: &str, symbol: &str, base_value: f64| {
            let raw_count = trading_sessions * 2;
            let mut features = Vec::with_capacity(raw_count);
            let mut symbols = Vec::with_capacity(raw_count);
            let mut values = Vec::with_capacity(raw_count);
            let mut events = Vec::with_capacity(raw_count);
            let mut available = Vec::with_capacity(raw_count);
            let mut labels = Vec::with_capacity(raw_count);
            let mut row_ids = Vec::with_capacity(raw_count);
            for (session, (label, open_ns)) in
                session_labels.iter().zip(session_opens.iter()).enumerate()
            {
                features.extend([feature_id.to_string(), feature_id.to_string()]);
                symbols.extend([symbol.to_string(), symbol.to_string()]);
                values.extend([base_value + session as f64, 1_000_000.0]);
                events.extend([*open_ns - 3_000_000_000, *open_ns - 1_000_000_000]);
                available.extend([*open_ns - 2_000_000_000, *open_ns]);
                labels.extend([label.clone(), label.clone()]);
                row_ids.extend([
                    format!("{feature_id}-{session:04}-eligible"),
                    format!("{feature_id}-{session:04}-late"),
                ]);
            }
            DataFrame::new(
                raw_count,
                vec![
                    Series::new("feature_id".into(), features).into(),
                    Series::new("symbol".into(), symbols).into(),
                    Series::new("value".into(), values).into(),
                    timestamp_column("event_timestamp", &events),
                    timestamp_column("available_timestamp", &available),
                    Series::new("source_session_label".into(), labels).into(),
                    Series::new("source_row_id".into(), row_ids).into(),
                ],
            )
            .unwrap()
        };

        let feature_ids = ["reference_alpha", "reference_beta"];
        let mut mapping_features = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_row_ids = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_source_sessions = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_destinations = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_cutoffs = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_opens = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_events = Vec::with_capacity(trading_sessions * feature_ids.len());
        let mut mapping_available = Vec::with_capacity(trading_sessions * feature_ids.len());
        for feature_id in feature_ids {
            for (session, (label, open_ns)) in
                session_labels.iter().zip(session_opens.iter()).enumerate()
            {
                mapping_features.push(feature_id.to_string());
                mapping_row_ids.push(format!("{feature_id}-{session:04}-eligible"));
                mapping_source_sessions.push(label.clone());
                mapping_destinations.push(Some(label.clone()));
                mapping_cutoffs.push(Some(*open_ns - 1_000_000_000));
                mapping_opens.push(Some(*open_ns));
                mapping_events.push(*open_ns - 3_000_000_000);
                mapping_available.push(*open_ns - 2_000_000_000);
            }
        }
        let mapping_count = mapping_features.len();
        let mapping = DataFrame::new(
            mapping_count,
            vec![
                Series::new("feature_id".into(), mapping_features).into(),
                Series::new("source_row_id".into(), mapping_row_ids).into(),
                Series::new("source_session_label".into(), mapping_source_sessions).into(),
                Series::new("destination_session_label".into(), mapping_destinations).into(),
                optional_timestamp_column("order_cutoff_timestamp", &mapping_cutoffs),
                optional_timestamp_column("destination_open_timestamp", &mapping_opens),
                timestamp_column("selected_event_timestamp", &mapping_events),
                timestamp_column("selected_available_timestamp", &mapping_available),
                Series::new("eligible".into(), vec![true; mapping_count]).into(),
                Series::new(
                    "reason".into(),
                    vec!["eligible_available_by_cutoff"; mapping_count],
                )
                .into(),
            ],
        )
        .unwrap();

        let mut operations = ProjectionOperationCounts::default();
        let context = build_reference_projection_context_with_observer(
            &mapping,
            &timeline,
            &sessions,
            &mut operations,
        )
        .unwrap();
        let mut alpha_reference = reference_stream();
        alpha_reference.feature_id = "reference_alpha".to_string();
        alpha_reference.table = "reference_alpha".to_string();
        let alpha = build_reference_frame_from_context_with_observer(
            &raw_rows_for("reference_alpha", "ALPHA", 1.0),
            &alpha_reference,
            &context,
            &mut operations,
        )
        .unwrap();
        assert_eq!(alpha.height(), execution_rows);
        assert_eq!(
            alpha
                .column("reference_alpha")
                .unwrap()
                .f64()
                .unwrap()
                .get(0),
            Some(1.0)
        );
        drop(alpha);

        let mut beta_reference = reference_stream();
        beta_reference.feature_id = "reference_beta".to_string();
        beta_reference.table = "reference_beta".to_string();
        let beta = build_reference_frame_from_context_with_observer(
            &raw_rows_for("reference_beta", "BETA", -1.0),
            &beta_reference,
            &context,
            &mut operations,
        )
        .unwrap();

        assert_eq!(beta.height(), execution_rows);
        assert_eq!(
            beta.column("reference_beta").unwrap().f64().unwrap().get(0),
            Some(-1.0)
        );
        assert_eq!(operations.destination_index_builds, 1);
        assert_eq!(operations.destination_rows_indexed, execution_rows);
        assert_eq!(operations.mapping_rows_read, trading_sessions * 2);
        assert_eq!(operations.mapping_rows_consumed, trading_sessions * 2);
        assert_eq!(operations.raw_rows_read, trading_sessions * 2 * 2);
        assert!(operations.raw_candidates_considered > 0);
        assert!(
            operations.raw_candidates_considered <= trading_sessions * 2 * 2,
            "reference selection must stay within the original linear scan bound"
        );
        assert_eq!(operations.destination_bucket_lookups, trading_sessions * 2);
        assert_eq!(operations.destination_rows_touched, execution_rows * 2);
    }

    #[test]
    fn reference_projection_fails_closed_for_missing_duplicate_or_tampered_mapping() {
        let reference = reference_rows();
        let timeline = reference_execution_timeline();
        let sessions = reference_destination_sessions();
        let mapping = eligibility_rows();

        let missing = mapping.slice(0, 1);
        assert!(build_reference_frame(
            &reference,
            &missing,
            &reference_stream(),
            &timeline,
            &sessions,
        )
        .unwrap_err()
        .contains("missing reference sessions"));

        let duplicate = mapping.vstack(&mapping.slice(0, 1)).unwrap();
        assert!(build_reference_frame(
            &reference,
            &duplicate,
            &reference_stream(),
            &timeline,
            &sessions,
        )
        .unwrap_err()
        .contains("ambiguous"));

        let mut wrong_selection = mapping.clone();
        wrong_selection
            .with_column(Series::new("source_row_id".into(), vec!["kospi-2", "kospi-3"]).into())
            .unwrap();
        wrong_selection
            .with_column(timestamp_column(
                "selected_event_timestamp",
                &[
                    parse_utc_nanos("2024-03-08T14:29:59Z").unwrap(),
                    parse_utc_nanos("2024-03-11T13:29:59Z").unwrap(),
                ],
            ))
            .unwrap();
        wrong_selection
            .with_column(timestamp_column(
                "selected_available_timestamp",
                &[
                    parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        assert!(build_reference_frame(
            &reference,
            &wrong_selection,
            &reference_stream(),
            &timeline,
            &sessions,
        )
        .unwrap_err()
        .contains("deterministic raw row"));

        let mut tampered_reference = reference;
        tampered_reference
            .with_column(timestamp_column(
                "available_timestamp",
                &[
                    parse_utc_nanos("2024-03-08T06:30:02Z").unwrap(),
                    parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                    parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                ],
            ))
            .unwrap();
        assert!(build_reference_frame(
            &tampered_reference,
            &mapping,
            &reference_stream(),
            &timeline,
            &sessions,
        )
        .unwrap_err()
        .contains("does not match raw reference"));
    }

    mod xm0d_tests {
        use super::*;

        fn zscore_spec(feature_id: &str) -> ComputedFieldSpec {
            ComputedFieldSpec {
                name: "reference_zscore".to_string(),
                op: "indicator.zscore".to_string(),
                source: Some(feature_id.to_string()),
                period: Some(250),
                evaluation_domain: Some(
                    crate::computed_fields::ComputedFieldEvaluationDomain::ReferenceStream {
                        feature_id: feature_id.to_string(),
                    },
                ),
                ..ComputedFieldSpec::default()
            }
        }

        fn projection_inputs(
            source_count: usize,
            execution_rows_per_session: usize,
        ) -> (
            ReferenceStream,
            DataFrame,
            DataFrame,
            DataFrame,
            Vec<MarketDataSessionWindowV2>,
        ) {
            // Artificially consistent session table for projection-unit evidence only;
            // it does not prove official calendar/kernel sealing or trading E2E.
            let reference = reference_stream();
            let base_open = parse_utc_nanos("2024-01-01T14:30:00Z").unwrap();
            let day_ns = 86_400_000_000_000i64;
            let minute_ns = 60_000_000_000i64;
            let mut source_values = Vec::with_capacity(source_count);
            let mut source_events = Vec::with_capacity(source_count);
            let mut source_available = Vec::with_capacity(source_count);
            let mut source_labels = Vec::with_capacity(source_count);
            let mut source_row_ids = Vec::with_capacity(source_count);
            let mut mapping_features = Vec::with_capacity(source_count);
            let mut mapping_row_ids = Vec::with_capacity(source_count);
            let mut mapping_source_labels = Vec::with_capacity(source_count);
            let mut mapping_dest_labels = Vec::with_capacity(source_count);
            let mut mapping_cutoffs = Vec::with_capacity(source_count);
            let mut mapping_opens = Vec::with_capacity(source_count);
            let mut mapping_events = Vec::with_capacity(source_count);
            let mut mapping_available = Vec::with_capacity(source_count);
            let mut session_windows = Vec::with_capacity(source_count);
            let mut execution_times = Vec::with_capacity(source_count * execution_rows_per_session);
            let mut execution_labels =
                Vec::with_capacity(source_count * execution_rows_per_session);

            for index in 0..source_count {
                let open_ns = base_open + index as i64 * day_ns;
                let label = format_timestamp(open_ns).unwrap()[..10].to_string();
                let row_id = format!("xm0d-row-{index:03}");
                let event_ns = open_ns - 3_000_000_000;
                let available_ns = open_ns - 2_000_000_000;
                source_values.push(if index == 250 {
                    1000.0
                } else {
                    (index + 1) as f64
                });
                source_events.push(event_ns);
                source_available.push(available_ns);
                source_labels.push(label.clone());
                source_row_ids.push(row_id.clone());
                mapping_features.push(reference.feature_id.clone());
                mapping_row_ids.push(row_id);
                mapping_source_labels.push(label.clone());
                mapping_dest_labels.push(Some(label.clone()));
                mapping_cutoffs.push(Some(open_ns - 1_000_000_000));
                mapping_opens.push(Some(open_ns));
                mapping_events.push(event_ns);
                mapping_available.push(available_ns);
                session_windows.push(MarketDataSessionWindowV2 {
                    session_label: label.clone(),
                    open_timestamp: format_timestamp(open_ns).unwrap(),
                    close_timestamp: format_timestamp(open_ns + 6 * 60 * 60 * 1_000_000_000)
                        .unwrap(),
                });
                for row in 0..execution_rows_per_session {
                    execution_times
                        .push(format_timestamp(open_ns + row as i64 * minute_ns).unwrap());
                    execution_labels.push(label.clone());
                }
            }

            let source = DataFrame::new(
                source_count,
                vec![
                    Series::new(
                        "feature_id".into(),
                        vec![reference.feature_id.clone(); source_count],
                    )
                    .into(),
                    Series::new("symbol".into(), vec!["FIXTURE"; source_count]).into(),
                    Series::new("value".into(), source_values).into(),
                    timestamp_column("event_timestamp", &source_events),
                    timestamp_column("available_timestamp", &source_available),
                    Series::new("source_session_label".into(), source_labels).into(),
                    Series::new("source_row_id".into(), source_row_ids).into(),
                ],
            )
            .unwrap();
            let mapping = DataFrame::new(
                source_count,
                vec![
                    Series::new("feature_id".into(), mapping_features).into(),
                    Series::new("source_row_id".into(), mapping_row_ids).into(),
                    Series::new("source_session_label".into(), mapping_source_labels).into(),
                    Series::new("destination_session_label".into(), mapping_dest_labels).into(),
                    optional_timestamp_column("order_cutoff_timestamp", &mapping_cutoffs),
                    optional_timestamp_column("destination_open_timestamp", &mapping_opens),
                    timestamp_column("selected_event_timestamp", &mapping_events),
                    timestamp_column("selected_available_timestamp", &mapping_available),
                    Series::new("eligible".into(), vec![true; source_count]).into(),
                    Series::new(
                        "reason".into(),
                        vec!["eligible_available_by_cutoff"; source_count],
                    )
                    .into(),
                ],
            )
            .unwrap();
            let timeline = DataFrame::new(
                execution_times.len(),
                vec![
                    Series::new("Time".into(), execution_times).into(),
                    Series::new("session_label".into(), execution_labels).into(),
                ],
            )
            .unwrap();
            (reference, source, mapping, timeline, session_windows)
        }

        fn projected_values(frame: &DataFrame) -> Vec<Option<f64>> {
            frame
                .column("reference_zscore")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .collect()
        }

        fn assert_same_value(actual: Option<f64>, expected: Option<f64>) {
            match (actual, expected) {
                (None, None) => {}
                (Some(left), Some(right)) if left.is_nan() && right.is_nan() => {}
                (Some(left), Some(right)) => assert!((left - right).abs() < 1e-12),
                other => panic!("projection prefix differs: {other:?}"),
            }
        }

        #[test]
        fn projection_output_allocation_starts_only_after_raw_index_is_released() {
            #[derive(Default)]
            struct LifetimeObserver {
                raw: Option<std::sync::Weak<()>>,
                allocations: usize,
            }
            impl ProjectionOperationObserver for LifetimeObserver {
                fn raw_index_created(&mut self, raw: std::sync::Weak<()>) {
                    self.raw = Some(raw);
                }
                fn projection_output_allocating(&mut self) {
                    assert!(
                        self.raw.as_ref().unwrap().upgrade().is_none(),
                        "large projection outputs must not overlap the raw reference index"
                    );
                    self.allocations += 1;
                }
            }
            for policy in [
                ExternalFeatureAlignmentPolicyV1::LegacyStrict,
                ExternalFeatureAlignmentPolicyV1::AsofAvailableV1,
            ] {
                let (mut reference, source, mapping, timeline, sessions) = projection_inputs(3, 2);
                reference.feature_identity.alignment.policy_version = policy;
                let context =
                    build_reference_projection_context(&mapping, &timeline, &sessions).unwrap();
                let mut observer = LifetimeObserver::default();
                let frames = build_reference_frames_from_context_with_observer(
                    &source,
                    &reference,
                    &context,
                    &[],
                    None,
                    &mut observer,
                )
                .unwrap();
                assert_eq!(observer.allocations, 1);
                assert!(frames.contains_key(&reference.feature_id));
            }
        }

        #[test]
        fn xm0d_source_rolling_is_computed_before_repeated_projection() {
            let (reference, source, mapping, timeline, sessions) = projection_inputs(251, 2);
            let mut context_observer = ProjectionOperationCounts::default();
            let context = build_reference_projection_context_with_observer(
                &mapping,
                &timeline,
                &sessions,
                &mut context_observer,
            )
            .unwrap();
            let specs = vec![zscore_spec(&reference.feature_id)];
            let mut projection_observer = ProjectionOperationCounts::default();
            let frames = build_reference_frames_from_context_with_observer(
                &source,
                &reference,
                &context,
                &specs,
                None,
                &mut projection_observer,
            )
            .unwrap();
            let base = frames.get(&reference.feature_id).unwrap();
            let derived = frames.get("reference_zscore").unwrap();
            for (base_name, derived_name) in [
                ("source_row_id".to_string(), "source_row_id".to_string()),
                ("event_timestamp".to_string(), "event_timestamp".to_string()),
                (
                    "available_timestamp".to_string(),
                    "available_timestamp".to_string(),
                ),
                (
                    format!("{}__eligible", reference.feature_id),
                    "reference_zscore__eligible".to_string(),
                ),
            ] {
                if base_name.ends_with("__eligible") {
                    // Renaming creates an array wrapper; the bitmap must still be shared.
                    let left = base
                        .column(&base_name)
                        .unwrap()
                        .bool()
                        .unwrap()
                        .downcast_iter()
                        .next()
                        .unwrap();
                    let right = derived
                        .column(&derived_name)
                        .unwrap()
                        .bool()
                        .unwrap()
                        .downcast_iter()
                        .next()
                        .unwrap();
                    assert_eq!(
                        left.values().as_slice().0.as_ptr(),
                        right.values().as_slice().0.as_ptr()
                    );
                } else {
                    let original = base
                        .column(&base_name)
                        .unwrap()
                        .as_materialized_series()
                        .chunks()[0]
                        .as_ref();
                    let reused = derived
                        .column(&derived_name)
                        .unwrap()
                        .as_materialized_series()
                        .chunks()[0]
                        .as_ref();
                    assert!(
                        std::ptr::eq(original, reused),
                        "derived reference fields must share identical evidence column {base_name}"
                    );
                }
            }
            let values = projected_values(frames.get("reference_zscore").unwrap());

            assert_eq!(values.len(), 502);
            assert!(values[..498]
                .iter()
                .all(|value| matches!(value, Some(item) if item.is_nan())));
            assert!((values[498].unwrap() - 1.721682675483424).abs() < 1e-12);
            assert!((values[499].unwrap() - 1.721682675483424).abs() < 1e-12);
            assert!((values[500].unwrap() - 9.600139138647917).abs() < 1e-12);
            assert!((values[501].unwrap() - 9.600139138647917).abs() < 1e-12);

            let (short_reference, short_source, short_mapping, short_timeline, short_sessions) =
                projection_inputs(250, 2);
            let mut short_context_observer = ProjectionOperationCounts::default();
            let short_context = build_reference_projection_context_with_observer(
                &short_mapping,
                &short_timeline,
                &short_sessions,
                &mut short_context_observer,
            )
            .unwrap();
            let mut short_projection_observer = ProjectionOperationCounts::default();
            let short_frames = build_reference_frames_from_context_with_observer(
                &short_source,
                &short_reference,
                &short_context,
                &[zscore_spec(&short_reference.feature_id)],
                None,
                &mut short_projection_observer,
            )
            .unwrap();
            let short_values = projected_values(short_frames.get("reference_zscore").unwrap());
            assert_eq!(short_values.len(), 500);
            for (actual, expected) in values[..500].iter().zip(short_values.iter()) {
                assert_same_value(*actual, *expected);
            }

            let mut mutated_source = source.clone();
            let mut mutated_values = mutated_source
                .column("value")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .map(|value| value.unwrap())
                .collect::<Vec<_>>();
            mutated_values[250] = -1000.0;
            mutated_source
                .with_column(Series::new("value".into(), mutated_values).into())
                .unwrap();
            let mut mutated_projection_observer = ProjectionOperationCounts::default();
            let mutated_frames = build_reference_frames_from_context_with_observer(
                &mutated_source,
                &reference,
                &context,
                &specs,
                None,
                &mut mutated_projection_observer,
            )
            .unwrap();
            let mutated_projected =
                projected_values(mutated_frames.get("reference_zscore").unwrap());
            assert_eq!(mutated_projected.len(), 502);
            for (actual, expected) in values[..500].iter().zip(mutated_projected.iter()) {
                assert_same_value(*actual, *expected);
            }
            assert!((values[500].unwrap() - mutated_projected[500].unwrap()).abs() > 1e-6);
            assert!((values[501].unwrap() - mutated_projected[501].unwrap()).abs() > 1e-6);
        }

        #[test]
        fn xm0d_projection_replay_respects_cutoff_and_rejects_late_source_identity() {
            let reference = reference_stream();
            let timeline = reference_execution_timeline();
            let sessions = reference_destination_sessions();
            let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();

            let mut at_cutoff_source = reference_rows();
            at_cutoff_source
                .with_column(timestamp_column(
                    "available_timestamp",
                    &[
                        first_open - 1_000_000_000,
                        parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                        parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                    ],
                ))
                .unwrap();
            let mut at_cutoff_mapping = eligibility_rows();
            at_cutoff_mapping
                .with_column(timestamp_column(
                    "selected_available_timestamp",
                    &[
                        first_open - 1_000_000_000,
                        parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                    ],
                ))
                .unwrap();
            let at_cutoff = build_reference_frame(
                &at_cutoff_source,
                &at_cutoff_mapping,
                &reference,
                &timeline,
                &sessions,
            )
            .unwrap();
            assert_eq!(
                bool_values(&at_cutoff, "reference_market_direction__eligible").unwrap(),
                vec![true, true, false]
            );

            let mut after_cutoff_source = reference_rows();
            after_cutoff_source
                .with_column(timestamp_column(
                    "available_timestamp",
                    &[
                        first_open,
                        first_open + 1_000_000_000,
                        parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                    ],
                ))
                .unwrap();
            let mut after_cutoff_mapping = eligibility_rows();
            after_cutoff_mapping
                .with_column(Series::new("source_row_id".into(), vec!["kospi-2", "kospi-3"]).into())
                .unwrap();
            after_cutoff_mapping
                .with_column(timestamp_column(
                    "selected_event_timestamp",
                    &[
                        parse_utc_nanos("2024-03-08T14:29:59Z").unwrap(),
                        parse_utc_nanos("2024-03-11T13:29:59Z").unwrap(),
                    ],
                ))
                .unwrap();
            after_cutoff_mapping
                .with_column(Series::new("eligible".into(), vec![false, false]).into())
                .unwrap();
            after_cutoff_mapping
                .with_column(
                    Series::new(
                        "reason".into(),
                        vec!["available_after_cutoff", "available_after_cutoff"],
                    )
                    .into(),
                )
                .unwrap();
            after_cutoff_mapping
                .with_column(timestamp_column(
                    "selected_available_timestamp",
                    &[
                        first_open + 1_000_000_000,
                        parse_utc_nanos("2024-03-11T13:30:00Z").unwrap(),
                    ],
                ))
                .unwrap();
            let after_cutoff = build_reference_frame(
                &after_cutoff_source,
                &after_cutoff_mapping,
                &reference,
                &timeline,
                &sessions,
            )
            .unwrap();
            assert_eq!(
                bool_values(&after_cutoff, "reference_market_direction__eligible").unwrap(),
                vec![false, false, false]
            );
            assert_eq!(
                optional_string_values(&after_cutoff, "source_row_id").unwrap(),
                vec![None, None, None]
            );
        }

        #[test]
        fn preflight_binding_accepts_only_verified_source_bytes() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().expect("XM-2A seal output");
            let manifest = xm2a_asof_manifest();
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2A real raw seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2A sealed manifest"),
            )
            .expect("XM-2A sealed manifest JSON");
            let mut request = xm2a_asof_request(&sealed);
            xm2d_add_fixture_selection_specs(&mut request);
            request.data_requirements.evaluation_policy = Some(serde_json::from_value(json!({
                "contract_version": "evaluation-policy.v1", "start_mode": "cold_start"
            })).unwrap());
            request.workflow.window = Some(serde_json::from_value(json!({
                "history_start": "2024-03-08", "start": "2024-03-08", "end": "2024-07-08"
            })).unwrap());
            request.request_hash = request.computed_hash().unwrap();
            let prepared=crate::preflight::command(false,serde_json::json!({"request":request,"rules_version":crate::preflight::RULES_VERSION}),&||false).unwrap();
            let input=serde_json::json!({"request":request,"rules_version":crate::preflight::RULES_VERSION,
                "plan_hash":prepared["plan_hash"],"sealed_manifest":sealed,"bundle_root":bundle_root});
            let bound=crate::preflight::command(true,input.clone(),&||false).unwrap();
            assert_eq!(bound["sealed_content_hash"],sealed.seal.content_hash);
            let evidence=bundle_root.join(&sealed.tables.execution_rows.path);
            std::fs::write(evidence,b"truncated fixture").unwrap();
            let failure=crate::preflight::command(true,input,&||false).unwrap_err();
            assert_eq!(failure.code,"invalid_bundle");
        }

        #[test]
        fn xm2a_runtime_projection_consumes_the_real_sealed_asof_bundle() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().expect("XM-2A seal output");
            let manifest = xm2a_asof_manifest();
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2A real raw seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2A sealed manifest"),
            )
            .expect("XM-2A sealed manifest JSON");
            let request = xm2a_asof_request(&sealed);
            let runtime =
                RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                    .expect("runtime must consume the sealed bundle through replay");
            let projected = runtime
                .tables
                .get("reference_market_direction")
                .and_then(|table| table.frame.as_ref())
                .expect("projected reference frame");
            assert_eq!(
                optional_string_values(projected, "source_row_id").unwrap(),
                vec![
                    Some("ks11-20240308".to_string()),
                    Some("ks11-20240311".to_string()),
                    Some("ks11-20240703".to_string()),
                    Some("ks11-20240705".to_string()),
                ]
            );
            assert_eq!(
                bool_values(projected, "reference_market_direction__eligible").unwrap(),
                vec![true, true, true, true]
            );
            assert_eq!(
                float_values(projected, "reference_market_direction").unwrap(),
                vec![-1.0, 1.0, 1.0, 1.0]
            );
        }

        #[test]
        fn runtime_source_progress_reports_real_rows_preserves_values_and_cancels() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().unwrap();
            let sealed_report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .unwrap();
            let root = sealed_report.bundle_root;
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(PathBuf::from(&root).join("manifest.json")).unwrap(),
            )
            .unwrap();
            let request = xm2a_asof_request(&sealed);
            let baseline = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &root,
                &mut RuntimeMarketDataOperationCounts::default(),
            )
            .unwrap();
            let expected = crate::market_data_kernel::replay_market_data_bundle_v3(
                MarketDataBundleV3ReplayInput {
                    manifest: sealed.clone(),
                    bundle_root: root.clone(),
                    batch_rows: 8192,
                },
            )
            .unwrap();
            let events = std::cell::RefCell::new(Vec::new());
            let never_cancel = || false;
            let phases = std::cell::RefCell::new(Vec::new());
            let phase_progress = |phase: &str, state: &str| {
                phases
                    .borrow_mut()
                    .push((phase.to_owned(), state.to_owned()))
            };
            let progress =
                |table: &str, rows: usize| events.borrow_mut().push((table.to_owned(), rows));
            let actual = RuntimeMarketDataBundle::from_v3_base_with_control(
                &request,
                &sealed,
                &root,
                &mut RuntimeMarketDataOperationCounts::default(),
                RuntimeReplayControl {
                    canceled: &never_cancel,
                    progress: &progress,
                    phase_progress: &phase_progress,
                },
            )
            .unwrap();
            assert!(phases
                .borrow()
                .iter()
                .any(|(phase, state)| phase == "raw_stream_bindings" && state == "completed"));
            assert!(phases
                .borrow()
                .iter()
                .any(|(phase, state)| phase == "execution_frames" && state == "completed"));
            let cancel_phase = std::cell::Cell::new(false);
            let cancel_after_validation = |phase: &str, state: &str| {
                if phase == "raw_stream_bindings" && state == "completed" {
                    cancel_phase.set(true);
                }
            };
            let canceled_view = RuntimeMarketDataBundle::from_v3_base_with_control(
                &request,
                &sealed,
                &root,
                &mut RuntimeMarketDataOperationCounts::default(),
                RuntimeReplayControl {
                    canceled: &|| cancel_phase.get(),
                    progress: &|_, _| {},
                    phase_progress: &cancel_after_validation,
                },
            );
            assert!(canceled_view
                .err()
                .unwrap()
                .contains("runtime_source_preparation_canceled"));
            assert_eq!(actual.content_hash, baseline.content_hash);
            assert_eq!(actual.row_count, baseline.row_count);
            let symbol = &sealed.execution_stream.symbols[0];
            assert_eq!(
                float_values(actual.tables["close"].frame.as_ref().unwrap(), symbol).unwrap(),
                float_values(baseline.tables["close"].frame.as_ref().unwrap(), symbol).unwrap()
            );
            assert_eq!(events.borrow().last().unwrap().1, expected.row_count);
            assert!(events.borrow().windows(2).all(|pair| pair[0].1 < pair[1].1));
            assert!(events
                .borrow()
                .iter()
                .all(|(table, rows)| !table.is_empty() && *rows > 0));
            let seed = EvaluationSeedContext {
                mode: EvaluationStartModeV1::ColdStart,
                history_start: "2024-03-08".into(),
                scoring_start: "2024-03-08".into(),
                scoring_end: "2024-07-05".into(),
                computation_start: "2024-03-08".into(),
            };
            let context: EffectiveScoringContextV1 = serde_json::from_value(serde_json::json!({
                "schema_version":"effective_scoring_context.v1", "request_hash":request.request_hash,
                "bundle_id":sealed.bundle_id, "bundle_content_hash":sealed.seal.content_hash,
                "coverage_facts_hash":"coverage", "roles_identity_hash":"roles", "planner_identity_hash":"plan",
                "requested_start":"2024-03-08", "requested_end":"2024-07-05",
                "effective_score_start":"2024-03-08", "effective_score_end":"2024-07-05",
                "history_start":"2024-03-08", "mode":"cold_start", "computation_start":"2024-03-08",
                "removed_leading":[], "removed_trailing":[], "batch_plan_hash":null,
                "common_effective_score_start":null, "common_effective_score_end":null,
                "candidate_proposed_score_start":null, "candidate_proposed_score_end":null
            })).unwrap();
            let mut shifted = context.clone();
            shifted.effective_score_start = "2024-03-11".into();
            let mut keys = std::collections::BTreeSet::new();
            for candidate_context in [None, Some(context), Some(shifted)] {
                let mut legacy_copy = baseline.clone();
                legacy_copy.effective_scoring_context = candidate_context.clone();
                let key = baseline
                    .source_domain_plan_key_for_context(
                        &request,
                        Some(&seed),
                        candidate_context.as_ref(),
                    )
                    .unwrap();
                assert_eq!(
                    key,
                    legacy_copy
                        .source_domain_plan_key(&request, Some(&seed))
                        .unwrap()
                );
                keys.insert(key);
                assert_eq!(
                    baseline
                        .source_domain_plan_key_for_context(
                            &request,
                            None,
                            candidate_context.as_ref()
                        )
                        .unwrap(),
                    legacy_copy.source_domain_plan_key(&request, None).unwrap()
                );
            }
            assert_eq!(
                keys.len(),
                3,
                "candidate scoring contexts must keep separate cache identities"
            );
            assert!(baseline.effective_scoring_context.is_none());
            let stop = std::cell::Cell::new(false);
            let canceled = || stop.get();
            let cancel_after_batch = |_: &str, _: usize| stop.set(true);
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let failure = RuntimeMarketDataBundle::from_v3_base_with_control(
                &request,
                &sealed,
                &root,
                &mut counts,
                RuntimeReplayControl {
                    canceled: &canceled,
                    progress: &cancel_after_batch,
                    phase_progress: &|_, _| {},
                },
            );
            assert!(failure
                .err()
                .unwrap()
                .contains("runtime_source_preparation_canceled"));
            assert_eq!(counts.bundle_replay_count, 0);
        }

        #[test]
        fn source_projection_shares_execution_time_buffer() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().unwrap();
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .unwrap();
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(PathBuf::from(&report.bundle_root).join("manifest.json")).unwrap(),
            )
            .unwrap();
            let request = xm2a_asof_request(&sealed);
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &report.bundle_root,
                &mut RuntimeMarketDataOperationCounts::default(),
            )
            .unwrap();
            let timeline = runtime.tables["execution_timeline"].frame.as_ref().unwrap();
            let projected = runtime.tables["reference_market_direction"]
                .frame
                .as_ref()
                .unwrap();
            assert_eq!(
                string_values(projected, "Time").unwrap(),
                string_values(timeline, "Time").unwrap()
            );
            let original = timeline
                .column("Time")
                .unwrap()
                .as_materialized_series()
                .chunks()[0]
                .as_ref();
            let projected = projected
                .column("Time")
                .unwrap()
                .as_materialized_series()
                .chunks()[0]
                .as_ref();
            assert!(
                std::ptr::eq(original, projected),
                "reference projection copied full Time history"
            );
        }

        #[test]
        fn runtime_candidate_clones_share_immutable_coverage_and_preserve_evidence() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().unwrap();
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE).unwrap(),
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .unwrap();
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(PathBuf::from(&report.bundle_root).join("manifest.json")).unwrap(),
            )
            .unwrap();
            let request = xm2a_asof_request(&sealed);
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &report.bundle_root,
                &mut RuntimeMarketDataOperationCounts::default(),
            )
            .unwrap();
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .unwrap();
            if let Some(path) = std::env::var_os("LO2CIN4BT_SHARED_COVERAGE_BASELINE") {
                let path = PathBuf::from(path);
                let actual = serde_json::to_value(&facts).unwrap();
                if path.exists() {
                    let expected: serde_json::Value =
                        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
                    assert_eq!(actual, expected, "sealed coverage evidence changed");
                } else {
                    std::fs::write(path, serde_json::to_vec_pretty(&actual).unwrap()).unwrap();
                }
            }
            assert!(!runtime.execution_coverage_facts.is_empty());
            let original_rows = runtime.execution_coverage_facts.materialize().unwrap();
            assert!(original_rows.len() > 1);
            let mut window = runtime.clone();
            window.slice_execution_coverage_facts(1, original_rows.len() - 1).unwrap();
            let window_rows = window.execution_coverage_facts.materialize().unwrap();
            assert_eq!(window_rows, original_rows[1..]);
            assert_eq!(runtime.execution_coverage_facts.materialize().unwrap(), original_rows);
            assert!(!Arc::ptr_eq(&window.execution_coverage_facts, &runtime.execution_coverage_facts));
            drop(window);
            let mut candidates = (0..620).map(|_| runtime.clone()).collect::<Vec<_>>();
            assert!(
                candidates.iter().all(|candidate| Arc::ptr_eq(
                    &candidate.execution_coverage_facts,
                    &runtime.execution_coverage_facts
                )),
                "candidate clones copied the full execution coverage history"
            );
            candidates[0].calendar = "candidate-local-identity".into();
            assert_eq!(candidates[1].calendar, runtime.calendar);
            let source_owner = Arc::downgrade(runtime.reference_materialization.as_ref().unwrap());
            drop(runtime);
            for candidate in &mut candidates {
                candidate.release_reference_source_frames();
                candidate.release_reference_source_frames();
            }
            assert!(
                source_owner.upgrade().is_none(),
                "raw reference preparation owner survived execution boundary"
            );
            assert!(candidates.iter().all(|candidate| candidate
                .reference_materialization
                .as_ref()
                .unwrap()
                .sources
                .is_empty()));
            let cloned_facts = candidates[1]
                .build_coverage_facts(&request.request_hash, &sealed)
                .unwrap();
            assert_eq!(
                cloned_facts, facts,
                "candidate clone changed coverage facts or hash"
            );
        }

        #[test]
        fn xm2d_runtime_coverage_facts_are_sealed_reproducible_and_dispatchable() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().expect("XM-2D coverage output");
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: serde_json::from_str(XM2A_MANIFEST_FIXTURE)
                    .expect("XM-2D legacy manifest"),
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D real raw seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json")).expect("XM-2D sealed manifest"),
            )
            .expect("XM-2D sealed manifest JSON");
            let mut request = xm2a_asof_request(&sealed);
            request.strategy.decision_plan.computed_fields = vec![
                json!({"name": "momentum_60", "op": "indicator.momentum", "source": "close", "period": 60}),
                json!({"name": "sma_200", "op": "indicator.sma", "source": "close", "period": 200}),
            ];
            request.request_hash = request.computed_hash().expect("XM-2D request hash");
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D coverage facts");
            let repeated = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D repeated coverage facts");
            assert_eq!(facts, repeated);
            assert!(!facts.coverage_facts_hash.is_empty());
            let changed_identity = runtime
                .build_coverage_facts("different-canonical-request-hash", &sealed)
                .expect("XM-2D changed-identity coverage facts");
            assert_ne!(
                facts.coverage_facts_hash,
                changed_identity.coverage_facts_hash
            );
            let mut changed_self = facts.clone();
            changed_self.coverage_facts_hash = "self-must-not-be-hashed".to_string();
            assert_eq!(
                changed_self
                    .finalize()
                    .expect("XM-2D self-excluded canonical hash")
                    .coverage_facts_hash,
                facts.coverage_facts_hash
            );
            assert_eq!(
                facts.streams.keys().cloned().collect::<Vec<_>>(),
                vec![
                    "execution_1d".to_string(),
                    "reference_market_direction".to_string()
                ]
            );
            assert_eq!(facts.execution_decision_grid.len(), 4);
            assert!(facts
                .execution_decision_grid
                .iter()
                .all(|fact| fact.expectation_status == "unknown"));
            let reference = facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D reference facts");
            assert_eq!(
                reference
                    .records
                    .iter()
                    .map(|fact| fact.projection_status.as_str())
                    .collect::<Vec<_>>(),
                vec!["usable", "usable", "usable", "usable"]
            );
            assert_eq!(
                reference.records[0].selected_source_row_id.as_deref(),
                Some("ks11-20240308")
            );
            assert!(reference.records.iter().all(|fact| {
                fact.selected_event_timestamp.is_some()
                    && fact.selected_available_timestamp.is_some()
                    && fact.expectation_status == "unknown"
            }));
            let mut json_facts = serde_json::to_value(&facts).expect("XM-2D JSON facts");
            assert!(json_facts.get("effective_start").is_none());
            assert!(json_facts.get("effective_end").is_none());
            assert!(json_facts.get("required_references").is_none());
            let reference_ids = sealed
                .reference_streams
                .iter()
                .map(|stream| stream.feature_id.clone())
                .collect();
            let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
                &request,
                &reference_ids,
                &sealed.bundle_id,
                &sealed.seal.content_hash,
            )
            .expect("XM-2D strategy input roles");
            assert_eq!(roles.analysis_status, "supported");
            assert!(!roles.roles_identity_hash.is_empty());
            json_facts["strategy_input_roles"] =
                serde_json::to_value(roles).expect("XM-2D strategy input roles JSON");
            let projection_interval_plan =
                crate::runtime_projection_interval::plan_projection_interval(
                    &request,
                    &facts,
                    &serde_json::from_value(json_facts["strategy_input_roles"].clone())
                        .expect("XM-2D strategy input roles typed"),
                )
                .expect("XM-2D projection interval plan");
            json_facts["projection_interval_plan"] = serde_json::to_value(projection_interval_plan)
                .expect("XM-2D projection interval plan JSON");
            let response = handle_engine_service_request(EngineServiceRequest {
                protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
                request_id: "xm2d-coverage-probe".to_string(),
                command: EngineServiceCommand::Execute,
                operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
                payload: serde_json::json!({
                    "engine_request": request,
                    "market_data_bundle": sealed,
                    "market_data_bundle_root": bundle_root.to_string_lossy(),
                }),
                deadline_unix_ms: None,
                resource_budget: EngineResourceBudget {
                    max_payload_bytes: Some(8 * 1024 * 1024),
                    max_operation_ms: None,
                },
            });
            assert_eq!(
                response.status,
                EngineServiceStatus::Ok,
                "XM-2D coverage probe error: {:?}",
                response.error
            );
            assert_eq!(response.result.expect("XM-2D probe result"), json_facts);

            let capabilities = handle_engine_service_request(EngineServiceRequest {
                protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
                request_id: "xm2d-capabilities".to_string(),
                command: EngineServiceCommand::Capabilities,
                operation: None,
                payload: Value::Null,
                deadline_unix_ms: None,
                resource_budget: EngineResourceBudget::default(),
            });
            assert_eq!(capabilities.status, EngineServiceStatus::Ok);
            assert!(
                capabilities.result.expect("XM-2D capabilities")["operations"]
                    .as_array()
                    .expect("XM-2D operation list")
                    .contains(&json!("market_data_bundle_v3_coverage_probe"))
            );

            let mut tampered_request = request.clone();
            tampered_request.request_hash = "0".repeat(64);
            let tampered_request_response = handle_engine_service_request(EngineServiceRequest {
                protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
                request_id: "xm2d-tampered-request".to_string(),
                command: EngineServiceCommand::Execute,
                operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
                payload: serde_json::json!({
                    "engine_request": tampered_request,
                    "market_data_bundle": sealed,
                    "market_data_bundle_root": bundle_root.to_string_lossy(),
                }),
                deadline_unix_ms: None,
                resource_budget: EngineResourceBudget {
                    max_payload_bytes: Some(8 * 1024 * 1024),
                    max_operation_ms: None,
                },
            });
            assert_eq!(tampered_request_response.status, EngineServiceStatus::Error);

            let mut tampered_bundle = sealed.clone();
            tampered_bundle.tables.execution_rows.logical_rows_hash = "0".repeat(64);
            let tampered_bundle_response = handle_engine_service_request(EngineServiceRequest {
                protocol_version: ENGINE_SERVICE_PROTOCOL_VERSION.to_string(),
                request_id: "xm2d-tampered-bundle".to_string(),
                command: EngineServiceCommand::Execute,
                operation: Some(EngineOperation::MarketDataBundleV3CoverageProbe),
                payload: serde_json::json!({
                    "engine_request": request,
                    "market_data_bundle": tampered_bundle,
                    "market_data_bundle_root": bundle_root.to_string_lossy(),
                }),
                deadline_unix_ms: None,
                resource_budget: EngineResourceBudget {
                    max_payload_bytes: Some(8 * 1024 * 1024),
                    max_operation_ms: None,
                },
            });
            assert_eq!(tampered_bundle_response.status, EngineServiceStatus::Error);
        }

        #[test]
        fn xm2d_runtime_coverage_facts_report_real_unavailable_projection() {
            let ingress = xm2a_raw_ingress();
            xm2a_write_before_first_destination_ingress(&ingress);
            let output = tempfile::tempdir().expect("XM-2D sparse coverage output");
            let mut manifest = xm2a_asof_manifest();
            manifest.tables.execution_rows.row_count = 1;
            manifest
                .tables
                .session_windows
                .get_mut("XNYS")
                .expect("XM-2D XNYS table")
                .row_count = 1;
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D sparse real raw seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2D sparse sealed manifest"),
            )
            .expect("XM-2D sparse manifest JSON");
            let mut request = xm2a_asof_request(&sealed);
            request.request_hash = request.computed_hash().expect("XM-2D sparse request hash");
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D sparse runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D sparse coverage facts");
            let reference = facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D sparse reference facts");
            assert_eq!(reference.records.len(), 1);
            assert_eq!(reference.records[0].projection_status, "unavailable");
            assert!(reference.records[0].selected_source_row_id.is_none());
            assert!(reference.records[0].selected_event_timestamp.is_none());
            assert!(reference.records[0].selected_available_timestamp.is_none());
            assert_eq!(reference.records[0].expectation_status, "unknown");
        }

        #[test]
        fn xm2d_real_sealed_facts_preserve_cutoff_boundary_and_candidate_boundary() {
            let ingress = xm2a_raw_ingress();
            let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
            let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
            xm2a_set_reference_available_times(
                &ingress,
                &[
                    first_open - 1_000_000_000,
                    second_open,
                    parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                    parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                    parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
                ],
            );
            let output = tempfile::tempdir().expect("XM-2D cutoff output");
            let mut manifest = xm2a_asof_manifest();
            xm2a_use_explicit_reference_availability(&mut manifest);
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "P365D",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "P365D",
            );
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D cutoff real seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2D cutoff sealed manifest"),
            )
            .expect("XM-2D cutoff manifest JSON");
            let mut request = xm2a_asof_request(&sealed);
            request.request_hash = request.computed_hash().expect("XM-2D cutoff request hash");
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D cutoff runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D cutoff facts");
            let reference = facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D cutoff reference facts");
            assert_eq!(
                reference.records[0].reason.as_deref(),
                Some("eligible_available_by_cutoff")
            );
            assert_eq!(reference.records[0].projection_status, "usable");
            assert_eq!(
                reference.records[0].decision_cutoff_timestamp.as_deref(),
                Some("2024-03-08T14:29:59Z")
            );
            assert_eq!(
                reference.records[0].selected_source_row_id.as_deref(),
                Some("ks11-20240308")
            );
            assert_eq!(
                reference.records[0].selected_available_timestamp.as_deref(),
                Some("2024-03-08T14:29:59Z")
            );
            assert_eq!(reference.records[0].observed_age_seconds, Some(1));
            assert_eq!(
                reference.records[1].reason.as_deref(),
                Some("eligible_available_by_cutoff")
            );

            let late_ingress = xm2a_raw_ingress();
            xm2a_set_reference_available_times(
                &late_ingress,
                &[
                    second_open,
                    second_open,
                    parse_utc_nanos("2024-07-03T06:30:01Z").expect("late third available"),
                    parse_utc_nanos("2024-07-04T06:30:01Z").expect("late fourth available"),
                    parse_utc_nanos("2024-07-05T06:30:01Z").expect("late fifth available"),
                ],
            );
            let late_output = tempfile::tempdir().expect("XM-2D after-cutoff output");
            let mut late_manifest = xm2a_asof_manifest();
            xm2a_use_explicit_reference_availability(&mut late_manifest);
            xm2a_set_max_age(
                &mut late_manifest.reference_streams[0].availability_identity,
                "P365D",
            );
            xm2a_set_max_age(
                &mut late_manifest.reference_streams[0]
                    .feature_identity
                    .availability,
                "P365D",
            );
            let late_report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: late_manifest,
                ingress_root: late_ingress.path().to_string_lossy().into_owned(),
                output_root: late_output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D after-cutoff real seal");
            let late_root = PathBuf::from(&late_report.bundle_root);
            let late_sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(late_root.join("manifest.json"))
                    .expect("XM-2D after-cutoff sealed manifest"),
            )
            .expect("XM-2D after-cutoff manifest JSON");
            let mut late_request = xm2a_asof_request(&late_sealed);
            late_request.request_hash = late_request
                .computed_hash()
                .expect("XM-2D after-cutoff request hash");
            let mut late_counts = RuntimeMarketDataOperationCounts::default();
            let late_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &late_request,
                &late_sealed,
                &late_root.to_string_lossy(),
                &mut late_counts,
            )
            .expect("XM-2D after-cutoff runtime base");
            let late_facts = late_runtime
                .build_coverage_facts(&late_request.request_hash, &late_sealed)
                .expect("XM-2D after-cutoff facts");
            let late_reference = late_facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D after-cutoff reference facts");
            // The sealed mapping omits a destination when no candidate is
            // cutoff-eligible; the prepared projection therefore has no
            // reason/candidate metadata to expose, rather than inventing it.
            assert_eq!(late_reference.records[0].reason, None);
            assert_eq!(late_reference.records[0].projection_status, "unavailable");
            assert!(late_reference.records[0]
                .decision_cutoff_timestamp
                .is_none());
            assert!(late_reference.records[0].selected_source_row_id.is_none());
            assert!(late_reference.records[0].selected_event_timestamp.is_none());
            assert!(late_reference.records[0]
                .selected_available_timestamp
                .is_none());
            assert_eq!(late_reference.records[0].expectation_status, "unknown");
        }

        #[test]
        fn xm2d_real_sealed_facts_preserve_stale_by_max_age_reason() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().expect("XM-2D stale output");
            let mut manifest = xm2a_asof_manifest();
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "PT1S",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "PT1S",
            );
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D stale real seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2D stale sealed manifest"),
            )
            .expect("XM-2D stale manifest JSON");
            let mut request = xm2a_asof_request(&sealed);
            request.request_hash = request.computed_hash().expect("XM-2D stale request hash");
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D stale runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D stale facts");
            let reference = facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D stale reference facts");
            assert_eq!(
                reference.records[0].reason.as_deref(),
                Some("stale_by_max_age")
            );
            assert_eq!(reference.records[0].projection_status, "unavailable");
            assert_eq!(
                reference.records[0].declared_max_age.as_deref(),
                Some("PT1S")
            );
            assert!(reference.records[0].selected_source_row_id.is_none());
            assert!(reference.records[0].selected_event_timestamp.is_none());
            assert!(reference.records[0].selected_available_timestamp.is_none());
            assert_eq!(reference.records[0].expectation_status, "unknown");
        }

        #[test]
        fn previous_session_proof_accepts_weekend_and_holiday_but_rejects_missing() {
            let sessions = vec!["2024-03-27".to_string(), "2024-03-28".to_string(), "2024-04-01".to_string(), "2024-04-02".to_string()];
            assert!(verify_previous_session_labels(&sessions, "2024-04-01", "2024-03-28").is_ok());
            let vix_sessions = vec!["2024-07-03".to_string(), "2024-07-04".to_string(), "2024-07-05".to_string()];
            assert!(verify_previous_session_labels(&vix_sessions, "2024-07-05", "2024-07-04").is_ok());
            assert!(verify_previous_session_labels(&vix_sessions, "2024-07-05", "2024-07-03").is_err());
            assert!(verify_previous_session_labels(&sessions, "2024-04-02", "2024-04-01").is_ok());
            assert!(verify_previous_session_labels(&sessions, "2024-04-02", "2024-03-28").is_err());
            assert!(verify_previous_session_labels(&sessions, "2024-03-27", "2024-03-26").is_err());
            assert!(verify_previous_session_labels(&sessions, "2024-04-01", "2024-04-01").is_err());
            let values = BTreeMap::from([("current".to_string(), Some(42.0)), ("upper".to_string(), None)]);
            assert!(condition_unknown_at_warmup(&json!({"field":"current","op":"gt","right_field":"upper"}), &values));
            assert!(!condition_unknown_at_warmup(&json!({"field":"current","op":"gt","value":7}), &values));
            assert!(!condition_unknown_at_warmup(&json!({"field":"unknown","op":"gt","value":7}), &values));
        }

        #[test]
        fn preopen_entry_exit_uses_original_sealed_mapping_at_open() {
            let ingress = xm2a_raw_ingress();
            let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
            let mut value = xm2a_asof_request_value(&sealed);
            value["strategy"]["strategy_profile_id"] = json!("selection_timing_portfolio");
            value["strategy"]["decision_plan"]["computed_fields"] = json!([{
                "name":"reference_signal", "op":"math.multiply", "source":"reference_market_direction", "value":1,
                "evaluation_domain":{"kind":"reference_stream","feature_id":"reference_market_direction"}
            }]);
            value["strategy"]["decision_plan"]["signals"] = json!({"entry":{"field":"reference_signal","op":"gt","value":0.0},"exit":{"field":"reference_signal","op":"le","value":0.0}});
            value["strategy"]["decision_plan"]["selection"] = json!({});
            value["strategy"]["decision_plan"]["allocation"] = json!({"method":"position_state","target_weight":1.0});
            value["strategy"]["decision_plan"]["rebalance"] = json!({});
            value["strategy"]["decision_plan"]["required_actions"] = json!(["set_target_weights"]);
            value["simulation"]["fill_model"]["actions"] = json!([
                {"signal":"entry","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":1.0}},
                {"signal":"exit","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}}
            ]);
            let mut request: EngineRequestV2 = serde_json::from_value(value).unwrap();
            request.request_hash = request.computed_hash().unwrap();
            let candidate_id = request.strategy.strategy_id.clone();
            let artifacts = tempfile::tempdir().unwrap();
            let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
                engine_request: request, market_data_bundle: sealed,
                market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: Some(artifacts.path().to_string_lossy().into_owned()), artifact_run_id: Some("preopen-test".into()),
            }).expect("reference source and open action must reconcile");
            let audit = &result["preopen_reference_action_audit"];
            assert_eq!(audit["schema_version"], "preopen_reference_action_audit.v1");
            assert_eq!(audit["contract_id"], "lo2cin4bt.preopen_reference_action_audit.v1");
            assert_eq!(audit["candidate_id"], candidate_id);
            assert!(!audit["actions"].as_array().unwrap().is_empty());
            assert!(audit["actions"][0]["execution_event_timestamp"].is_string());
            assert!(result["artifact_bundle"].is_object());
        }

        #[test]
        fn asof_materialized_reference_drives_reset_timer_through_sealed_execution() {
            let ingress = xm2a_raw_ingress();
            let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
            let mut value = xm2a_asof_request_value(&sealed);
            value["strategy"]["strategy_profile_id"] = json!("calendar_event_portfolio");
            value["strategy"]["decision_plan"]["computed_fields"] = json!([{
                "name":"reference_signal", "op":"math.multiply", "source":"reference_market_direction", "value":1,
                "evaluation_domain":{"kind":"reference_stream","feature_id":"reference_market_direction"}
            }]);
            value["strategy"]["decision_plan"]["signals"] = json!({"entry":{"field":"reference_signal","op":"gt","value":0.0},"conflict_policy":"reset_timer_on_reentry_signal"});
            value["strategy"]["decision_plan"]["selection"] = json!({});
            value["strategy"]["decision_plan"]["allocation"] = json!({"method":"fixed_weights","weights":{"SNDK":0.0}});
            value["strategy"]["decision_plan"]["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
            value["simulation"]["fill_model"]["position_policy"] = json!({"on_entry_signal_while_holding":"reset_timer"});
            value["simulation"]["fill_model"]["actions"] = json!([
                {"signal":"rebalance","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}},
                {"signal":"entry","offset_bars":0,"price":"open","action":"set_target_weights","weights":{"SNDK":1.0}},
                {"signal":"entry","offset_bars":2,"price":"open","action":"set_target_weights","weights":{"SNDK":0.0}}
            ]);
            let mut request: EngineRequestV2 = serde_json::from_value(value).expect("reset request");
            request.request_hash = request.computed_hash().expect("reset hash");
            let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
                engine_request: request.clone(), market_data_bundle: sealed.clone(),
                market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: None, artifact_run_id: None,
            }).expect("sealed asof reset timer must execute");
            assert_eq!(result["results"].as_array().map(Vec::len), Some(1));
            request.simulation.risk["requires_previous_source_session_proof"] = json!(true);
            request.request_hash = request.computed_hash().expect("required proof hash");
            let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
                engine_request: request, market_data_bundle: sealed,
                market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: None, artifact_run_id: None,
            }).expect_err("different source calendar cannot claim previous-session proof");
            assert!(error.to_string().contains("previous source session proof"), "{error}");
        }

        #[test]
        fn xm2d_real_sealed_stale_facts_reject_deferred_pre_session_proof() {
            let ingress = xm2a_raw_ingress();
            let output = tempfile::tempdir().expect("XM-2D deferred stale output");
            let mut manifest = xm2a_asof_manifest();
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "PT1S",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "PT1S",
            );
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2D deferred stale real seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2D deferred stale sealed manifest"),
            )
            .expect("XM-2D deferred stale manifest JSON");
            let mut request = xm2a_asof_request_with_sma2(&sealed);
            request.strategy.decision_plan.signals["position_decision"] = json!({
                "kind": "long_short_flat",
                "field": "reference_sma2",
                "positive": "long",
                "negative": "short",
                "zero": "flat",
                "missing": "no_action"
            });
            request.strategy.decision_plan.allocation["method"] = json!("position_state");
            request.strategy.decision_plan.allocation["long_weight"] = json!(1.0);
            request.strategy.decision_plan.allocation["short_weight"] = json!(-1.0);
            request.strategy.decision_plan.allocation["flat_weight"] = json!(0.0);
            request.simulation.fill_model["actions"] = json!([
                {
                    "signal": "position_decision",
                    "offset_bars": 0,
                    "price": "open",
                    "action": "apply_position_decision"
                },
                {
                    "signal": "position_decision",
                    "offset_bars": 0,
                    "price": "close",
                    "action": "flatten"
                }
            ]);
            request.request_hash = request
                .computed_hash()
                .expect("XM-2D deferred stale request hash");
            let mut runtime =
                RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                    .expect("XM-2D deferred stale runtime materialization");
            let error = runtime
                .issue_sealed_pre_session_proof(&request)
                .expect_err("stale sealed facts must not issue deferred proof");
            assert!(error.contains("missing, stale, or late mapping"), "{error}");
        }

        #[test]
        fn xm2d_real_sealed_projection_j1_common_overlap_and_optional_narrower() {
            let ingress = xm2a_raw_ingress();
            xm2d_write_five_destination_ingress(&ingress);
            let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
            let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
            xm2a_set_reference_available_times(
                &ingress,
                &[
                    first_open + 1_000_000_000,
                    second_open - 1_000_000_000,
                    parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                    parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
                    parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
                ],
            );
            let mut manifest = xm2a_asof_manifest();
            manifest.tables.execution_rows.row_count = 5;
            manifest
                .tables
                .session_windows
                .get_mut("XNYS")
                .expect("XM-2D J1 XNYS table")
                .row_count = 5;
            xm2a_use_explicit_reference_availability(&mut manifest);
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "P2D",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "P2D",
            );
            let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);

            let mut required_request = xm2a_asof_request_with_sma2(&sealed);
            xm2d_add_fixture_selection_specs(&mut required_request);
            required_request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
            required_request.request_hash = required_request
                .computed_hash()
                .expect("XM-2D J1 required request hash");
            let mut required_counts = RuntimeMarketDataOperationCounts::default();
            let required_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &required_request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut required_counts,
            )
            .expect("XM-2D J1 required runtime base");
            let required_facts = required_runtime
                .build_coverage_facts(&required_request.request_hash, &sealed)
                .expect("XM-2D J1 required sealed facts");
            let reference = required_facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D J1 reference facts");
            assert_eq!(required_facts.execution_decision_grid.len(), 5);
            assert_eq!(reference.records.len(), 5);
            assert_eq!(reference.records[0].projection_status, "unavailable");
            assert!(reference.records[1..4]
                .iter()
                .all(|record| record.projection_status == "usable"));
            assert_eq!(reference.records[4].projection_status, "unavailable");
            let reference_ids = sealed
                .reference_streams
                .iter()
                .map(|stream| stream.feature_id.clone())
                .collect();
            let required_roles = crate::runtime_input_roles::analyze_strategy_input_roles(
                &required_request,
                &reference_ids,
                &sealed.bundle_id,
                &sealed.seal.content_hash,
            )
            .expect("XM-2D J1 required role analysis");
            assert_eq!(
                required_roles.required_reference_ids,
                vec!["reference_market_direction"]
            );
            assert!(required_roles.comparison_only_reference_ids.is_empty());
            let required_plan = crate::runtime_projection_interval::plan_projection_interval(
                &required_request,
                &required_facts,
                &required_roles,
            )
            .expect("XM-2D J1 required projection plan");
            assert_eq!(
                required_plan.required_input_ids,
                vec![
                    "execution_1d".to_string(),
                    "reference_market_direction".to_string()
                ]
            );
            assert_eq!(
                required_plan.proposed_projection_start.as_deref(),
                Some("2024-03-11")
            );
            assert_eq!(
                required_plan.proposed_projection_end.as_deref(),
                Some("2024-07-05")
            );
            assert_eq!(required_plan.removed_leading.len(), 1);
            assert_eq!(required_plan.removed_trailing.len(), 1);
            assert!(required_plan.internal_projection_gaps.is_empty());
            assert_eq!(
                required_plan.strict_coverage_status,
                "unverified_expectations"
            );

            let mut optional_request = xm2a_asof_request_with_sma2(&sealed);
            xm2d_add_fixture_selection_specs(&mut optional_request);
            optional_request.strategy.decision_plan.selection["rank_by"] = "momentum_60".into();
            optional_request.request_hash = optional_request
                .computed_hash()
                .expect("XM-2D J1 optional request hash");
            let mut optional_counts = RuntimeMarketDataOperationCounts::default();
            let optional_runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &optional_request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut optional_counts,
            )
            .expect("XM-2D J1 optional runtime base");
            let optional_facts = optional_runtime
                .build_coverage_facts(&optional_request.request_hash, &sealed)
                .expect("XM-2D J1 optional sealed facts");
            let optional_roles = crate::runtime_input_roles::analyze_strategy_input_roles(
                &optional_request,
                &reference_ids,
                &sealed.bundle_id,
                &sealed.seal.content_hash,
            )
            .expect("XM-2D J1 optional role analysis");
            assert!(optional_roles.required_reference_ids.is_empty());
            assert_eq!(
                optional_roles.comparison_only_reference_ids,
                vec!["reference_market_direction"]
            );
            let optional_plan = crate::runtime_projection_interval::plan_projection_interval(
                &optional_request,
                &optional_facts,
                &optional_roles,
            )
            .expect("XM-2D J1 optional projection plan");
            assert_eq!(optional_plan.required_input_ids, vec!["execution_1d"]);
            assert_eq!(
                optional_plan.proposed_projection_start.as_deref(),
                Some("2024-03-08")
            );
            assert_eq!(
                optional_plan.proposed_projection_end.as_deref(),
                Some("2024-07-08")
            );
            assert!(optional_plan.removed_leading.is_empty());
            assert!(optional_plan.removed_trailing.is_empty());
            assert!(optional_plan.internal_projection_gaps.is_empty());
            assert_eq!(
                optional_plan.strict_coverage_status,
                "unverified_expectations"
            );
        }

        #[test]
        fn xm2d_real_sealed_projection_j2_internal_gap_preserves_exact_reason() {
            let ingress = xm2a_raw_ingress();
            let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
            let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
            xm2a_set_reference_available_times(
                &ingress,
                &[
                    first_open - 1_000_000_000,
                    second_open + 1_000_000_000,
                    parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                    parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                    parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
                ],
            );
            let mut manifest = xm2a_asof_manifest();
            xm2a_use_explicit_reference_availability(&mut manifest);
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "P1D",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "P1D",
            );
            let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
            let mut request = xm2a_asof_request_with_sma2(&sealed);
            xm2d_add_fixture_selection_specs(&mut request);
            request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
            request.request_hash = request.computed_hash().expect("XM-2D J2 request hash");
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D J2 runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D J2 sealed facts");
            let reference = facts
                .streams
                .get("reference_market_direction")
                .expect("XM-2D J2 reference facts");
            assert_eq!(
                reference
                    .records
                    .iter()
                    .map(|record| record.projection_status.as_str())
                    .collect::<Vec<_>>(),
                vec!["usable", "unavailable", "usable", "usable"]
            );
            assert_eq!(
                reference.records[1].reason.as_deref(),
                Some("stale_by_max_age")
            );
            let reference_ids = sealed
                .reference_streams
                .iter()
                .map(|stream| stream.feature_id.clone())
                .collect();
            let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
                &request,
                &reference_ids,
                &sealed.bundle_id,
                &sealed.seal.content_hash,
            )
            .expect("XM-2D J2 role analysis");
            assert_eq!(
                roles.required_reference_ids,
                vec!["reference_market_direction"]
            );
            let plan = crate::runtime_projection_interval::plan_projection_interval(
                &request, &facts, &roles,
            )
            .expect("XM-2D J2 projection plan");
            assert_eq!(
                plan.proposed_projection_start.as_deref(),
                Some("2024-03-08")
            );
            assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-07-05"));
            assert!(plan.removed_leading.is_empty());
            assert!(plan.removed_trailing.is_empty());
            assert_eq!(plan.internal_projection_gaps.len(), 1);
            assert_eq!(
                plan.internal_projection_gaps[0].stream_id,
                "reference_market_direction"
            );
            assert_eq!(plan.internal_projection_gaps[0].session_label, "2024-03-11");
            assert_eq!(
                plan.internal_projection_gaps[0].reason.as_deref(),
                Some("stale_by_max_age")
            );
            assert_eq!(
                plan.strict_coverage_status,
                "blocked_required_projection_gap"
            );
        }

        #[test]
        fn xm2d_real_sealed_projection_j3_cold_sma3_and_unused_nan_do_not_clip_raw_dates() {
            let ingress = xm2a_raw_ingress();
            let (_output, sealed, bundle_root) =
                xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
            let mut request_value = xm2a_asof_request_value(&sealed);
            request_value["data_requirements"]["evaluation_policy"] = json!({
                "contract_version": "evaluation-policy.v1",
                "start_mode": "cold_start"
            });
            request_value["strategy"]["decision_plan"]["computed_fields"] = json!([
                {
                    "name": "reference_sma3",
                    "op": "indicator.sma",
                    "source": "reference_market_direction",
                    "period": 3,
                    "evaluation_domain": {
                        "kind": "reference_stream",
                        "feature_id": "reference_market_direction"
                    }
                },
                {
                    "name": "unused_nan",
                    "op": "indicator.sma",
                    "source": "close",
                    "period": 3
                },
                {
                    "name": "momentum_60",
                    "op": "indicator.momentum",
                    "source": "close",
                    "period": 60
                },
                {
                    "name": "sma_200",
                    "op": "indicator.sma",
                    "source": "close",
                    "period": 200
                }
            ]);
            request_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
                json!("reference_sma3");
            let mut request: EngineRequestV2 =
                serde_json::from_value(request_value).expect("XM-2D J3 request");
            request.request_hash = request.computed_hash().expect("XM-2D J3 request hash");
            assert_eq!(
                request
                    .data_requirements
                    .evaluation_policy
                    .as_ref()
                    .expect("XM-2D J3 cold evaluation policy")
                    .start_mode,
                EvaluationStartModeV1::ColdStart
            );
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let runtime = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("XM-2D J3 runtime base");
            let facts = runtime
                .build_coverage_facts(&request.request_hash, &sealed)
                .expect("XM-2D J3 sealed facts");
            assert_eq!(facts.execution_decision_grid.len(), 4);
            assert_eq!(
                facts
                    .execution_decision_grid
                    .first()
                    .expect("XM-2D J3 first raw date")
                    .session_label,
                "2024-03-08"
            );
            assert_eq!(
                facts
                    .execution_decision_grid
                    .last()
                    .expect("XM-2D J3 last raw date")
                    .session_label,
                "2024-07-05"
            );
            let reference_ids = sealed
                .reference_streams
                .iter()
                .map(|stream| stream.feature_id.clone())
                .collect();
            let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
                &request,
                &reference_ids,
                &sealed.bundle_id,
                &sealed.seal.content_hash,
            )
            .expect("XM-2D J3 role analysis");
            assert_eq!(
                roles.required_reference_ids,
                vec!["reference_market_direction"]
            );
            assert!(roles.comparison_only_reference_ids.is_empty());
            assert!(!roles
                .required_execution_fields
                .contains(&"unused_nan".to_string()));
            assert_eq!(counts.source_domain_materialization_count, 0);
            assert_eq!(counts.source_domain_feature_compute_count, 0);
            let plan = crate::runtime_projection_interval::plan_projection_interval(
                &request, &facts, &roles,
            )
            .expect("XM-2D J3 projection plan");
            assert_eq!(
                plan.proposed_projection_start.as_deref(),
                Some("2024-03-08")
            );
            assert_eq!(plan.proposed_projection_end.as_deref(), Some("2024-07-05"));
            assert!(plan.removed_leading.is_empty());
            assert!(plan.removed_trailing.is_empty());
            assert!(plan.internal_projection_gaps.is_empty());
            assert_eq!(plan.strict_coverage_status, "unverified_expectations");
            assert!(plan
                .unresolved_expectation_ids
                .iter()
                .any(|id| id.starts_with("reference_market_direction:")));
        }

        #[test]
        fn xm2a_runtime_projection_consumes_real_sealed_empty_sparse_mapping_before_first_source() {
            let ingress = xm2a_raw_ingress();
            xm2a_write_before_first_destination_ingress(&ingress);
            let output = tempfile::tempdir().expect("XM-2A empty sparse seal output");
            let mut manifest = xm2a_asof_manifest();
            manifest.tables.execution_rows.row_count = 1;
            manifest
                .tables
                .session_windows
                .get_mut("XNYS")
                .expect("XM-2A XNYS table")
                .row_count = 1;
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2A real empty sparse seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2A empty sparse sealed manifest"),
            )
            .expect("XM-2A empty sparse manifest JSON");
            assert_eq!(
                sealed
                    .tables
                    .eligibility_mapping
                    .as_ref()
                    .expect("sealed empty sparse mapping table")
                    .row_count,
                0
            );
            let request = xm2a_asof_request(&sealed);
            let runtime =
                RuntimeMarketDataBundle::from_v3(&request, &sealed, &bundle_root.to_string_lossy())
                    .expect("runtime must consume sealed empty sparse bundle");
            let projected = runtime
                .tables
                .get("reference_market_direction")
                .and_then(|table| table.frame.as_ref())
                .expect("empty sparse projected reference frame");
            assert_eq!(projected.height(), 1);
            assert_eq!(
                bool_values(projected, "reference_market_direction__eligible").unwrap(),
                vec![false]
            );
            assert_eq!(
                optional_string_values(projected, "source_row_id").unwrap(),
                vec![None]
            );
            assert_eq!(
                projected
                    .column("reference_market_direction")
                    .unwrap()
                    .f64()
                    .unwrap()
                    .get(0),
                None
            );
        }

        #[test]
        fn xm2a_runtime_projection_reuses_one_source_row_from_real_sealed_bundle() {
            let ingress = xm2a_raw_ingress();
            xm2a_remove_late_reference_rows(&ingress);
            let output = tempfile::tempdir().expect("XM-2A source reuse seal output");
            let mut manifest = xm2a_asof_manifest();
            manifest
                .tables
                .reference_rows
                .get_mut("reference_market_direction")
                .expect("XM-2A reference table")
                .row_count = 3;
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].availability_identity,
                "P3D",
            );
            xm2a_set_max_age(
                &mut manifest.reference_streams[0].feature_identity.availability,
                "P3D",
            );
            assert_eq!(
                manifest.reference_streams[0]
                    .availability_identity
                    .max_age(),
                "P3D"
            );
            assert_eq!(
                manifest.reference_streams[0]
                    .feature_identity
                    .availability
                    .max_age(),
                "P3D"
            );
            let report = seal_market_data_bundle_v3(MarketDataBundleV3SealInput {
                draft_manifest: manifest,
                ingress_root: ingress.path().to_string_lossy().into_owned(),
                output_root: output.path().to_string_lossy().into_owned(),
                batch_rows: 2,
            })
            .expect("XM-2A source reuse seal");
            let bundle_root = PathBuf::from(&report.bundle_root);
            let sealed: MarketDataBundleV3 = serde_json::from_slice(
                &std::fs::read(bundle_root.join("manifest.json"))
                    .expect("XM-2A source reuse manifest"),
            )
            .expect("XM-2A source reuse manifest JSON");
            let mapping = sealed
                .tables
                .eligibility_mapping
                .as_ref()
                .expect("source reuse mapping");
            assert_eq!(mapping.row_count, 4);
            let request = xm2a_asof_request_with_sma2(&sealed);
            let mut counts = RuntimeMarketDataOperationCounts::default();
            let base = RuntimeMarketDataBundle::from_v3_base_with_counts(
                &request,
                &sealed,
                &bundle_root.to_string_lossy(),
                &mut counts,
            )
            .expect("runtime base must consume sealed source reuse bundle");
            let runtime = base
                .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
                .expect("runtime source-domain SMA2 materialization");
            assert_eq!(counts.source_domain_materialization_count, 1);
            assert_eq!(counts.source_domain_feature_compute_count, 1);
            let projected = runtime
                .tables
                .get("reference_market_direction")
                .and_then(|table| table.frame.as_ref())
                .expect("source reuse projected reference frame");
            assert_eq!(
                optional_string_values(projected, "source_row_id").unwrap(),
                vec![
                    Some("ks11-20240308".to_string()),
                    Some("ks11-20240311".to_string()),
                    Some("ks11-20240703".to_string()),
                    Some("ks11-20240703".to_string()),
                ]
            );
            assert_eq!(
                float_values(projected, "reference_market_direction").unwrap(),
                vec![-1.0, 1.0, -1.0, -1.0]
            );
            assert_eq!(
                bool_values(projected, "reference_market_direction__eligible").unwrap(),
                vec![true, true, true, true]
            );
            let sma2 = runtime
                .tables
                .get("reference_sma2")
                .and_then(|table| table.frame.as_ref())
                .expect("source-domain SMA2 frame");
            let sma_values = sma2
                .column("reference_sma2")
                .unwrap()
                .f64()
                .unwrap()
                .iter()
                .collect::<Vec<_>>();
            assert!(sma_values[0].is_some_and(f64::is_nan));
            assert_eq!(sma_values[1..], [Some(0.0), Some(0.0), Some(0.0)]);
        }

        #[test]
        fn xm2a_asof_reuses_one_source_row_across_destinations_at_ttl_equality() {
            let mut reference = reference_stream();
            reference.feature_identity.alignment.policy_version =
                ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
            reference.feature_identity.alignment.session_relation =
                "latest_available_at_destination_cutoff".to_string();
            reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
            if let AvailabilityIdentity::ExplicitColumn { max_age, .. } =
                &mut reference.availability_identity
            {
                // 31h - 1s: the equality destination below is exactly fresh,
                // while its +1ns sibling is stale.
                *max_age = "PT111599S".to_string();
            }
            let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").unwrap();
            let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").unwrap();
            let third_open = parse_utc_nanos("2024-03-12T20:29:58Z").unwrap();
            let fourth_open = third_open + 1;
            let first_event = parse_utc_nanos("2024-03-08T06:30:00Z").unwrap();
            let first_available = parse_utc_nanos("2024-03-08T06:30:01Z").unwrap();
            let second_event = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
            let second_available = parse_utc_nanos("2024-03-11T13:29:59Z").unwrap();
            let mapping = DataFrame::new(
                4,
                vec![
                    Series::new("feature_id".into(), vec!["reference_market_direction"; 4]).into(),
                    Series::new(
                        "source_row_id".into(),
                        vec!["kospi-1", "kospi-3", "kospi-3", "kospi-3"],
                    )
                    .into(),
                    Series::new(
                        "source_session_label".into(),
                        vec!["2024-03-08", "2024-03-11", "2024-03-11", "2024-03-11"],
                    )
                    .into(),
                    Series::new(
                        "destination_session_label".into(),
                        vec![
                            Some("2024-03-08"),
                            Some("2024-03-11"),
                            Some("2024-03-12"),
                            Some("2024-03-12-expired"),
                        ],
                    )
                    .into(),
                    optional_timestamp_column(
                        "order_cutoff_timestamp",
                        &[
                            Some(first_open - 1_000_000_000),
                            Some(second_open - 1_000_000_000),
                            Some(third_open - 1_000_000_000),
                            Some(fourth_open - 1_000_000_000),
                        ],
                    ),
                    optional_timestamp_column(
                        "destination_open_timestamp",
                        &[
                            Some(first_open),
                            Some(second_open),
                            Some(third_open),
                            Some(fourth_open),
                        ],
                    ),
                    timestamp_column(
                        "selected_event_timestamp",
                        &[first_event, second_event, second_event, second_event],
                    ),
                    timestamp_column(
                        "selected_available_timestamp",
                        &[
                            first_available,
                            second_available,
                            second_available,
                            second_available,
                        ],
                    ),
                    Series::new("eligible".into(), vec![true, true, true, false]).into(),
                    Series::new(
                        "reason".into(),
                        vec![
                            "eligible_available_by_cutoff",
                            "eligible_available_by_cutoff",
                            "eligible_available_by_cutoff",
                            "stale_by_max_age",
                        ],
                    )
                    .into(),
                ],
            )
            .expect("as-of source reuse mapping");
            let timeline = DataFrame::new(
                4,
                vec![
                    Series::new(
                        "Time".into(),
                        vec![
                            "2024-03-08T14:30:00Z",
                            "2024-03-11T13:30:00Z",
                            "2024-03-12T20:29:58Z",
                            "2024-03-12T20:29:58.000000001Z",
                        ],
                    )
                    .into(),
                    Series::new(
                        "session_label".into(),
                        vec![
                            "2024-03-08",
                            "2024-03-11",
                            "2024-03-12",
                            "2024-03-12-expired",
                        ],
                    )
                    .into(),
                ],
            )
            .expect("as-of destination timeline");
            let sessions = vec![
                MarketDataSessionWindowV2 {
                    session_label: "2024-03-08".to_string(),
                    open_timestamp: "2024-03-08T14:30:00Z".to_string(),
                    close_timestamp: "2024-03-08T21:00:00Z".to_string(),
                },
                MarketDataSessionWindowV2 {
                    session_label: "2024-03-11".to_string(),
                    open_timestamp: "2024-03-11T13:30:00Z".to_string(),
                    close_timestamp: "2024-03-11T20:00:00Z".to_string(),
                },
                MarketDataSessionWindowV2 {
                    session_label: "2024-03-12".to_string(),
                    open_timestamp: "2024-03-12T20:29:58Z".to_string(),
                    close_timestamp: "2024-03-12T21:00:00Z".to_string(),
                },
                MarketDataSessionWindowV2 {
                    session_label: "2024-03-12-expired".to_string(),
                    open_timestamp: "2024-03-12T20:29:58.000000001Z".to_string(),
                    close_timestamp: "2024-03-12T21:00:00Z".to_string(),
                },
            ];
            let context = build_reference_projection_context(&mapping, &timeline, &sessions)
                .expect("as-of source reuse context");
            let mut observer = ProjectionOperationCounts::default();
            let mut raw_rows = reference_rows();
            raw_rows
                .replace(
                    "available_timestamp",
                    timestamp_column(
                        "available_timestamp",
                        &[
                            first_available,
                            parse_utc_nanos("2024-03-08T14:30:00Z").unwrap(),
                            second_available,
                        ],
                    ),
                )
                .expect("replace synthetic source availability");
            let projected = build_reference_frame_from_context_with_observer(
                &raw_rows,
                &reference,
                &context,
                &mut observer,
            )
            .expect("as-of source reuse projection");
            assert_eq!(
                optional_string_values(&projected, "source_row_id").unwrap(),
                vec![
                    Some("kospi-1".to_string()),
                    Some("kospi-3".to_string()),
                    Some("kospi-3".to_string()),
                    None,
                ]
            );
            assert_eq!(
                projected
                    .column("reference_market_direction")
                    .unwrap()
                    .f64()
                    .unwrap()
                    .iter()
                    .collect::<Vec<_>>(),
                vec![Some(-1.0), Some(1.0), Some(1.0), None]
            );
            assert_eq!(
                bool_values(&projected, "reference_market_direction__eligible").unwrap(),
                vec![true, true, true, false]
            );
            assert_eq!(observer.mapping_rows_consumed, 4);
            assert_eq!(observer.destination_rows_touched, 3);

            let cold_seed = EvaluationSeedContext {
                mode: EvaluationStartModeV1::ColdStart,
                history_start: "2024-03-08".to_string(),
                scoring_start: "2024-03-11".to_string(),
                scoring_end: "2024-03-12-expired".to_string(),
                computation_start: "2024-03-11".to_string(),
            };
            let sma3_spec = ComputedFieldSpec {
                name: "reference_sma3".to_string(),
                op: "indicator.sma".to_string(),
                source: Some(reference.feature_id.clone()),
                period: Some(3),
                evaluation_domain: Some(
                    crate::computed_fields::ComputedFieldEvaluationDomain::ReferenceStream {
                        feature_id: reference.feature_id.clone(),
                    },
                ),
                ..ComputedFieldSpec::default()
            };
            let mut cold_observer = ProjectionOperationCounts::default();
            let mut cold_frames = build_reference_frames_from_context_with_observer(
                &raw_rows,
                &reference,
                &context,
                &[sma3_spec],
                Some(&cold_seed),
                &mut cold_observer,
            )
            .expect("cold as-of source reuse projection");
            let cold_projected = cold_frames
                .remove(&reference.feature_id)
                .expect("cold projected source frame");
            let cold_sma3 = cold_frames
                .remove("reference_sma3")
                .expect("cold source SMA3 frame");
            assert_eq!(
                optional_string_values(&cold_projected, "source_row_id").unwrap(),
                vec![
                    Some("kospi-1".to_string()),
                    Some("kospi-3".to_string()),
                    Some("kospi-3".to_string()),
                    None,
                ]
            );
            assert_eq!(
                optional_string_values(&cold_projected, "event_timestamp").unwrap(),
                vec![
                    Some("2024-03-08T06:30:00Z".to_string()),
                    Some("2024-03-11T13:29:59Z".to_string()),
                    Some("2024-03-11T13:29:59Z".to_string()),
                    None,
                ]
            );
            assert_eq!(
                optional_string_values(&cold_projected, "available_timestamp").unwrap(),
                vec![
                    Some("2024-03-08T06:30:01Z".to_string()),
                    Some("2024-03-11T13:29:59Z".to_string()),
                    Some("2024-03-11T13:29:59Z".to_string()),
                    None,
                ]
            );
            assert!(
                cold_sma3
                    .column("reference_sma3")
                    .unwrap()
                    .f64()
                    .unwrap()
                    .iter()
                    .all(|value| value.is_none_or(f64::is_nan)),
                "three destination carries of one cold-horizon source observation must not make SMA3 ready"
            );
            assert_eq!(cold_observer.destination_rows_touched, 3);
        }

        #[test]
        fn xm2a_asof_accepts_empty_sparse_mapping_before_first_source() {
            let mut reference = reference_stream();
            reference.feature_identity.alignment.policy_version =
                ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
            reference.feature_identity.alignment.session_relation =
                "latest_available_at_destination_cutoff".to_string();
            reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
            let empty_mapping = DataFrame::new(
                0,
                vec![
                    Series::new("feature_id".into(), Vec::<&str>::new()).into(),
                    Series::new("source_row_id".into(), Vec::<&str>::new()).into(),
                    Series::new("source_session_label".into(), Vec::<&str>::new()).into(),
                    Series::new(
                        "destination_session_label".into(),
                        Vec::<Option<&str>>::new(),
                    )
                    .into(),
                    optional_timestamp_column("order_cutoff_timestamp", &[]),
                    optional_timestamp_column("destination_open_timestamp", &[]),
                    timestamp_column("selected_event_timestamp", &[]),
                    timestamp_column("selected_available_timestamp", &[]),
                    Series::new("eligible".into(), Vec::<bool>::new()).into(),
                    Series::new("reason".into(), Vec::<&str>::new()).into(),
                ],
            )
            .expect("empty sparse mapping frame");
            let timeline = DataFrame::new(
                1,
                vec![
                    Series::new("Time".into(), vec!["2024-03-01T14:30:00Z"]).into(),
                    Series::new("session_label".into(), vec!["2024-03-01"]).into(),
                ],
            )
            .expect("before-first timeline");
            let sessions = vec![MarketDataSessionWindowV2 {
                session_label: "2024-03-01".to_string(),
                open_timestamp: "2024-03-01T14:30:00Z".to_string(),
                close_timestamp: "2024-03-01T21:00:00Z".to_string(),
            }];
            let projected = build_reference_frame(
                &reference_rows(),
                &empty_mapping,
                &reference,
                &timeline,
                &sessions,
            )
            .expect("all-before-first sparse mapping is valid");
            assert_eq!(
                bool_values(&projected, "reference_market_direction__eligible").unwrap(),
                vec![false]
            );
            assert_eq!(
                optional_string_values(&projected, "source_row_id").unwrap(),
                vec![None]
            );
        }

        #[test]
        fn xm2a_asof_rejects_deleted_mapping_for_a_destination_with_a_candidate() {
            let mut reference = reference_stream();
            reference.feature_identity.alignment.policy_version =
                ExternalFeatureAlignmentPolicyV1::AsofAvailableV1;
            reference.feature_identity.alignment.session_relation =
                "latest_available_at_destination_cutoff".to_string();
            reference.feature_identity.alignment.carry_policy = "bounded_by_max_age".to_string();
            let missing_mapping = eligibility_rows().slice(0, 1);
            let error = build_reference_frame(
                &reference_rows(),
                &missing_mapping,
                &reference,
                &reference_execution_timeline(),
                &reference_destination_sessions(),
            )
            .expect_err("deleted as-of destination mapping must fail closed");
            assert!(error.contains("missing destination"));

            let mut wrong_source_session = eligibility_rows().slice(0, 1);
            wrong_source_session
                .with_column(Series::new("source_session_label".into(), vec!["2024-03-09"]).into())
                .expect("tamper source session label");
            let error = build_reference_frame(
                &reference_rows(),
                &wrong_source_session,
                &reference,
                &reference_execution_timeline(),
                &reference_destination_sessions(),
            )
            .expect_err("tampered as-of source session label must fail closed");
            assert!(error.contains("deterministic raw row"));

            let duplicate_destination = eligibility_rows().slice(0, 1);
            let duplicate_destination = duplicate_destination
                .vstack(&duplicate_destination)
                .expect("duplicate as-of destination mapping");
            let error = build_reference_frame(
                &reference_rows(),
                &duplicate_destination,
                &reference,
                &reference_execution_timeline(),
                &reference_destination_sessions(),
            )
            .expect_err("duplicate as-of destination mapping must fail closed");
            assert!(error.contains("duplicate destinations"));

            let mut orphan_destination = eligibility_rows().slice(0, 1);
            orphan_destination
                .with_column(
                    Series::new("destination_session_label".into(), vec![Some("2024-03-12")])
                        .into(),
                )
                .expect("tamper orphan destination label");
            let error = build_reference_frame(
                &reference_rows(),
                &orphan_destination,
                &reference,
                &reference_execution_timeline(),
                &reference_destination_sessions(),
            )
            .expect_err("orphan as-of destination mapping must fail closed");
            assert!(error.contains("destination session"));
        }
    }
    fn xm2c_runtime_coverage(
        manifest: &MarketDataBundleV3,
        calendar_id: &str,
        timezone: &str,
        first: Option<&str>,
        last: Option<&str>,
    ) -> StreamRequestCoverageV1 {
        let calendar = manifest.calendars.get(calendar_id).expect("calendar");
        let mut window = WindowIdentityV1 {
            kind: WindowIdentityKindV1::SessionDate,
            start: "2024-03-01".to_string(),
            end_exclusive: "2024-07-06".to_string(),
            boundary: WindowIdentityBoundaryV1::LeftClosedRightOpen,
            calendar_id: calendar_id.to_string(),
            timezone: timezone.to_string(),
            calendar_rules_version: calendar.rules_version.clone(),
            calendar_logical_rows_hash: calendar.logical_rows_hash.clone(),
            identity_hash: String::new(),
        };
        window.identity_hash = window.computed_identity_hash().expect("window hash");
        let table = manifest
            .tables
            .session_windows
            .get(&calendar.session_window_table)
            .expect("session table");
        let mut materialized = MaterializedCoverageV1 {
            coverage_kind: "session_windows".to_string(),
            calendar_identity: CalendarIdentityV1 {
                calendar_id: calendar_id.to_string(),
                timezone: timezone.to_string(),
                calendar_rules_version: calendar.rules_version.clone(),
                logical_rows_hash: calendar.logical_rows_hash.clone(),
            },
            requested_window_identity_hash: window.identity_hash.clone(),
            session_window_table: calendar.session_window_table.clone(),
            session_window_table_logical_hash: table.logical_rows_hash.clone(),
            first_session_label: first.map(str::to_string),
            last_session_label: last.map(str::to_string),
            session_count: table.row_count as u64,
            row_count: table.row_count as u64,
            coverage_identity_hash: String::new(),
        };
        materialized.coverage_identity_hash = materialized
            .computed_identity_hash()
            .expect("coverage hash");
        StreamRequestCoverageV1 {
            declared_request_window: window,
            materialized_coverage: Some(materialized),
        }
    }

    #[test]
    fn xm2c_runtime_accepts_independent_sealed_coverage_and_rejects_tamper() {
        let mut manifest: MarketDataBundleV3 =
            serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("v3 manifest");
        let mut request = xm2a_asof_request(&manifest);
        let execution = xm2c_runtime_coverage(
            &manifest,
            "XNYS",
            "America/New_York",
            Some("2024-03-08"),
            Some("2024-07-05"),
        );
        let reference = xm2c_runtime_coverage(
            &manifest,
            "XKRX",
            "Asia/Seoul",
            Some("2024-03-08"),
            Some("2024-07-05"),
        );
        request.data_requirements.request_coverage = Some(RequestCoverageContractV1 {
            contract_version: "xm2c-1".to_string(),
            execution: execution.clone(),
            references: BTreeMap::from([(
                "reference_market_direction".to_string(),
                reference.clone(),
            )]),
        });
        manifest.request_coverage_contract_version = Some("xm2c-1".to_string());
        manifest.execution_stream.request_coverage =
            Some(serde_json::to_value(&execution).expect("execution coverage"));
        manifest.reference_streams[0].request_coverage =
            Some(serde_json::to_value(&reference).expect("reference coverage"));
        validate_runtime_request_coverage(&request, &manifest).expect("coverage is contained");
        assert_ne!(execution, reference);

        let mut tampered = manifest.clone();
        let value = tampered.reference_streams[0]
            .request_coverage
            .as_mut()
            .expect("reference coverage");
        value["declared_request_window"]["calendar_id"] = json!("XNYS");
        assert!(validate_runtime_request_coverage(&request, &tampered).is_err());
    }
    #[test]
    fn xm2c_runtime_requires_materialized_coverage_and_preserves_legacy() {
        let legacy_manifest: MarketDataBundleV3 =
            serde_json::from_str(XM2A_MANIFEST_FIXTURE).expect("legacy manifest");
        let legacy_request = xm2a_asof_request(&legacy_manifest);
        validate_runtime_request_coverage(&legacy_request, &legacy_manifest)
            .expect("legacy request remains compatible");

        let mut manifest = legacy_manifest.clone();
        manifest
            .tables
            .session_windows
            .get_mut("XKRX")
            .unwrap()
            .row_count = 0;
        let execution = xm2c_runtime_coverage(
            &manifest,
            "XNYS",
            "America/New_York",
            Some("2024-03-08"),
            Some("2024-07-05"),
        );
        let reference = xm2c_runtime_coverage(&manifest, "XKRX", "Asia/Seoul", None, None);
        let mut request = xm2a_asof_request(&manifest);
        request.data_requirements.request_coverage = Some(RequestCoverageContractV1 {
            contract_version: "xm2c-1".to_string(),
            execution: execution.clone(),
            references: BTreeMap::from([(
                "reference_market_direction".to_string(),
                reference.clone(),
            )]),
        });
        manifest.request_coverage_contract_version = Some("xm2c-1".to_string());
        manifest.execution_stream.request_coverage =
            Some(serde_json::to_value(&execution).expect("execution coverage"));
        manifest.reference_streams[0].request_coverage =
            Some(serde_json::to_value(&reference).expect("reference coverage"));
        validate_runtime_request_coverage(&request, &manifest)
            .expect("explicit all-closed zero remains valid");

        manifest.reference_streams[0]
            .request_coverage
            .as_mut()
            .unwrap()["materialized_coverage"] = Value::Null;
        let error = validate_runtime_request_coverage(&request, &manifest).unwrap_err();
        assert!(error.contains("coverage") || error.contains("invalid"));
    }

    #[test]
    fn unmasked_source_computation_reuses_input_buffer() {
        let context = ReferenceProjectionContext {
            source_sessions: HashMap::new(),
            spill_storage: None,
            execution_times: Series::new("Time".into(), Vec::<String>::new()).into(),
            first_execution_session: None,
            destination_row_indices: DestinationSessionIndex {
                rows_by_session: HashMap::new(),
                indexed_row_count: 0,
            },
            sessions: HashMap::new(),
            mappings_by_feature: HashMap::new(),
        };
        let seed = EvaluationSeedContext {
            mode: EvaluationStartModeV1::Prehistory,
            history_start: "2024-01-01".to_string(),
            scoring_start: "2024-01-02".to_string(),
            scoring_end: "2024-01-03".to_string(),
            computation_start: "2024-01-01".to_string(),
        };
        let input = vec![10.0, 20.0, 30.0];
        let backed = StoredField::new(NumericHistory::from_slice(&input).unwrap());
        let available = Series::new("available".into(), [1_i64, 2, 3]);
        for seed in [None, Some(&seed)] {
            let retained =
                backed_source_domain_values(&backed, available.i64().unwrap(), &context, seed)
                    .unwrap();
            assert!(Arc::ptr_eq(&retained.0, &backed.0));
            let values =
                source_domain_computation_values(&input, available.i64().unwrap(), &context, seed)
                    .expect("unmasked computation");
            assert_eq!(&values[..], &input[..]);
            assert_eq!(
                values.as_ptr(),
                input.as_ptr(),
                "unmasked source computation must not duplicate the source buffer"
            );
        }
    }

    #[test]
    fn materialized_plan_spills_have_separate_lifetimes_and_shared_clone_cleanup() {
        let ingress = xm2a_raw_ingress();
        let (_output, sealed, root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let request = xm2a_asof_request_with_sma2(&sealed);
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let mut base = RuntimeMarketDataBundle::from_v3_base_with_counts(
            &request,
            &sealed,
            &root.to_string_lossy(),
            &mut counts,
        )
        .unwrap();
        let state = Arc::make_mut(base.reference_materialization.as_mut().unwrap());
        Arc::make_mut(&mut state.projection_context).spill_storage =
            Some(Arc::new(ReplaySpillStorage::new().unwrap()));
        let first = base
            .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
            .unwrap();
        let second = base
            .materialize_source_domain_fields_with_counts(&request, None, &mut counts)
            .unwrap();
        let first_path = first
            ._reference_spill_lease
            .as_ref()
            .unwrap()
            .directory_path();
        let second_path = second
            ._reference_spill_lease
            .as_ref()
            .unwrap()
            .directory_path();
        assert_ne!(first_path, second_path);
        let clone = first.clone();
        drop(first);
        assert!(first_path.exists());
        drop(clone);
        assert!(!first_path.exists());
        assert!(second_path.exists());
        assert_eq!(second.tables["reference_sma2"].row_count, base.row_count);
        drop(second);
        assert!(!second_path.exists());
    }

    #[test]
    fn cold_source_seed_masks_only_pre_horizon_available_observations() {
        let scoring_start = "2024-01-02";
        let context = ReferenceProjectionContext {
            source_sessions: HashMap::new(),
            spill_storage: None,
            execution_times: Series::new(
                "Time".into(),
                vec!["2024-01-02T21:00:00Z", "2024-01-03T21:00:00Z"],
            )
            .into(),
            first_execution_session: Some(scoring_start.to_string()),
            destination_row_indices: DestinationSessionIndex {
                rows_by_session: HashMap::new(),
                indexed_row_count: 2,
            },
            sessions: HashMap::from([(
                scoring_start.to_string(),
                MarketDataSessionWindowV2 {
                    session_label: scoring_start.to_string(),
                    open_timestamp: "2024-01-02T14:30:00Z".to_string(),
                    close_timestamp: "2024-01-02T21:00:00Z".to_string(),
                },
            )]),
            mappings_by_feature: HashMap::new(),
        };
        let seed = EvaluationSeedContext {
            mode: EvaluationStartModeV1::ColdStart,
            history_start: "2024-01-01".to_string(),
            scoring_start: scoring_start.to_string(),
            scoring_end: "2024-01-03".to_string(),
            computation_start: scoring_start.to_string(),
        };
        let input = [10.0, 20.0, 30.0];
        let values = source_domain_computation_values(
            &input,
            Series::new(
                "available".into(),
                [
                    parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
                    parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
                    parse_utc_nanos("2024-01-03T14:30:00Z").unwrap(),
                ],
            )
            .i64()
            .unwrap(),
            &context,
            Some(&seed),
        )
        .expect("cold source seed view");
        assert!(values[0].is_nan());
        assert_eq!(values[1..], [20.0, 30.0]);
        let available = Series::new(
            "available".into(),
            [
                parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
                parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
                parse_utc_nanos("2024-01-03T14:30:00Z").unwrap(),
            ],
        );
        let backed = StoredField::new(NumericHistory::from_slice(&input).unwrap());
        let actual =
            backed_source_domain_values(&backed, available.i64().unwrap(), &context, Some(&seed))
                .unwrap();
        assert_eq!(
            actual
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>(),
            values
                .iter()
                .map(|value| value.to_bits())
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn prehistory_source_seed_preserves_all_permitted_observations() {
        let context = ReferenceProjectionContext {
            source_sessions: HashMap::new(),
            spill_storage: None,
            execution_times: Series::new("Time".into(), Vec::<String>::new()).into(),
            first_execution_session: Some("2024-01-02".to_string()),
            destination_row_indices: DestinationSessionIndex {
                rows_by_session: HashMap::new(),
                indexed_row_count: 0,
            },
            sessions: HashMap::new(),
            mappings_by_feature: HashMap::new(),
        };
        let seed = EvaluationSeedContext {
            mode: EvaluationStartModeV1::Prehistory,
            history_start: "2024-01-01".to_string(),
            scoring_start: "2024-01-02".to_string(),
            scoring_end: "2024-01-03".to_string(),
            computation_start: "2024-01-01".to_string(),
        };
        let input = [10.0, 20.0];
        let values = source_domain_computation_values(
            &input,
            Series::new(
                "available".into(),
                [
                    parse_utc_nanos("2024-01-01T21:00:00Z").unwrap(),
                    parse_utc_nanos("2024-01-02T14:30:00Z").unwrap(),
                ],
            )
            .i64()
            .unwrap(),
            &context,
            Some(&seed),
        )
        .expect("prehistory source seed view");
        assert_eq!(&values[..], &[10.0, 20.0]);
    }

    #[test]
    fn f2d4a_real_v3_single_internal_gap_blocks_before_runtime_accounting() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open - 1_000_000_000,
                second_open + 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("F2D4A XNYS session table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P1D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P1D",
        );
        let (_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request.request_hash = request.computed_hash().expect("F2D4A request hash");
        let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request,
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
        })
        .expect_err("required internal projection gap must block actual V3 execution");
        let text = error.to_string();
        assert!(text.contains("projection_required_internal_gap"), "{text}");
        assert!(text.contains("reference_market_direction"), "{text}");
    }

    #[test]
    fn f2d4a_real_v3_single_all_usable_unknown_expectations_attaches_diagnostic() {
        let ingress = xm2a_raw_ingress();
        let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut request = xm2a_asof_request(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.request_hash = request.computed_hash().expect("F2D4A control request hash");
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("F2D4A no-reference role analysis");
        assert!(roles.required_reference_ids.is_empty());
        assert_eq!(
            roles.comparison_only_reference_ids,
            vec!["reference_market_direction"]
        );
        assert!(roles.reasons.iter().any(|reason| {
            reason.role == "comparison_only" && reason.target == "reference_market_direction"
        }));
        assert!(!roles
            .reasons
            .iter()
            .any(|reason| reason.role == "required_reference"));
        let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request,
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("f2d4a-all-usable".to_string()),
        })
        .expect("all-usable unknown expectation must not block V3 execution");
        let diagnostic = result
            .get("results")
            .and_then(Value::as_array)
            .and_then(|results| results.first())
            .and_then(|candidate| candidate.get("projection_admission"))
            .expect("successful result must carry projection admission diagnostic");
        assert_eq!(diagnostic["schema_version"], "projection_admission.v1");
        assert_eq!(
            diagnostic["strict_coverage_status"],
            "unverified_expectations"
        );
        let unresolved = diagnostic["unresolved_expectation_ids"]
            .as_array()
            .expect("unresolved expectation ids must be an array")
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .expect("unresolved id must be a string")
                    .to_string()
            })
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            unresolved,
            std::collections::BTreeSet::from([
                "execution_1d:2024-03-08".to_string(),
                "execution_1d:2024-03-11".to_string(),
                "execution_1d:2024-07-03".to_string(),
                "execution_1d:2024-07-05".to_string(),
            ])
        );
        assert!(unresolved
            .iter()
            .all(|id| !id.starts_with("reference_market_direction:")));
    }

    #[test]
    fn f2d4a_real_v3_single_required_reference_unknown_expectations_attaches_diagnostic() {
        let ingress = xm2a_raw_ingress();
        let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request.request_hash = request
            .computed_hash()
            .expect("F2D4A required-reference request hash");
        let reference_ids = sealed
            .reference_streams
            .iter()
            .map(|stream| stream.feature_id.clone())
            .collect();
        let roles = crate::runtime_input_roles::analyze_strategy_input_roles(
            &request,
            &reference_ids,
            &sealed.bundle_id,
            &sealed.seal.content_hash,
        )
        .expect("F2D4A required-reference role analysis");
        assert_eq!(
            roles.required_reference_ids,
            vec!["reference_market_direction"]
        );
        assert!(roles.comparison_only_reference_ids.is_empty());
        assert!(roles.reasons.iter().any(|reason| {
            reason.role == "required_reference" && reason.target == "reference_market_direction"
        }));
        let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request,
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("f2d4a-required-reference".to_string()),
        })
        .expect("all-usable required reference must not block V3 execution");
        let diagnostic = result
            .get("results")
            .and_then(Value::as_array)
            .and_then(|results| results.first())
            .and_then(|candidate| candidate.get("projection_admission"))
            .expect("required-reference result must carry projection admission diagnostic");
        assert_eq!(diagnostic["schema_version"], "projection_admission.v1");
        assert_eq!(
            diagnostic["strict_coverage_status"],
            "unverified_expectations"
        );
        let unresolved = diagnostic["unresolved_expectation_ids"]
            .as_array()
            .expect("required-reference unresolved ids must be an array")
            .iter()
            .map(|value| {
                value
                    .as_str()
                    .expect("required-reference id must be a string")
                    .to_string()
            })
            .collect::<std::collections::BTreeSet<_>>();
        assert_eq!(
            unresolved,
            std::collections::BTreeSet::from([
                "execution_1d:2024-03-08".to_string(),
                "execution_1d:2024-03-11".to_string(),
                "execution_1d:2024-07-03".to_string(),
                "execution_1d:2024-07-05".to_string(),
                "reference_market_direction:2024-03-08".to_string(),
                "reference_market_direction:2024-03-11".to_string(),
                "reference_market_direction:2024-07-03".to_string(),
                "reference_market_direction:2024-07-05".to_string(),
            ])
        );
    }

    #[test]
    fn f2d4a_real_v3_batch_all_admissions_attach_candidate_specific_diagnostics() {
        let ingress = xm2a_raw_ingress();
        let (output, sealed, bundle_root) = xm2d_seal_asof_manifest(xm2a_asof_manifest(), &ingress);
        let mut no_reference = xm2a_asof_request(&sealed);
        xm2d_add_fixture_selection_specs(&mut no_reference);
        no_reference.request_id = "f2d4a-no-reference".to_string();
        no_reference.strategy.base_strategy_id = "f2d4a-no-reference".to_string();
        no_reference.strategy.strategy_id = "f2d4a-no-reference:single_backtest:fixed".to_string();
        no_reference.request_hash = no_reference
            .computed_hash()
            .expect("F2D4A no-reference batch request hash");
        let mut required_reference = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut required_reference);
        required_reference.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        required_reference.request_id = "f2d4a-required-reference".to_string();
        required_reference.strategy.base_strategy_id = "f2d4a-required-reference".to_string();
        required_reference.strategy.strategy_id =
            "f2d4a-required-reference:single_backtest:fixed".to_string();
        required_reference.request_hash = required_reference
            .computed_hash()
            .expect("F2D4A required-reference batch request hash");
        let requests = vec![no_reference.clone(), required_reference.clone()];
        let result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: requests,
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("f2d4a-batch".to_string()),
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("all valid real-v3 batch candidates must execute");
        assert_eq!(result["execution_mode"], "grouped");
        let candidates = result["result"]["results"]
            .as_array()
            .expect("grouped batch candidates");
        assert_eq!(candidates.len(), 2);
        let by_id = candidates
            .iter()
            .map(|candidate| {
                (
                    candidate["candidate_id"].as_str().unwrap().to_string(),
                    candidate,
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let no_reference_id = "f2d4a-no-reference:single_backtest:fixed";
        let required_reference_id = "f2d4a-required-reference:single_backtest:fixed";
        let no_reference_diagnostic = by_id
            .get(no_reference_id)
            .and_then(|candidate| candidate.get("projection_admission"))
            .expect("no-reference candidate diagnostic");
        assert_eq!(
            no_reference_diagnostic["request_hash"],
            no_reference.request_hash
        );
        assert_eq!(
            no_reference_diagnostic["strict_coverage_status"],
            "unverified_expectations"
        );
        let required_reference_diagnostic = by_id
            .get(required_reference_id)
            .and_then(|candidate| candidate.get("projection_admission"))
            .expect("required-reference candidate diagnostic");
        assert_eq!(
            required_reference_diagnostic["request_hash"],
            required_reference.request_hash
        );
        assert_eq!(
            required_reference_diagnostic["strict_coverage_status"],
            "unverified_expectations"
        );
        let required_ids = required_reference_diagnostic["unresolved_expectation_ids"]
            .as_array()
            .expect("required-reference batch unresolved ids")
            .iter()
            .map(|value| value.as_str().unwrap().to_string())
            .collect::<std::collections::BTreeSet<_>>();
        assert!(required_ids
            .iter()
            .any(|id| id.starts_with("reference_market_direction:")));
        assert!(result.get("source_domain_cache").is_some());
    }

    #[test]
    fn f2d4b2_compatible_grid_executes_common_labels() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open + 1_000_000_000,
                second_open - 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("F2D4B2 XNYS session table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P2D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P2D",
        );
        let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let with_explicit_policy = |request: EngineRequestV2| {
            let mut value = serde_json::to_value(&request).expect("F2D4B2 request value");
            value["data_requirements"]["evaluation_policy"] = json!({
                "contract_version": "evaluation-policy.v1",
                "start_mode": "cold_start"
            });
            value["workflow"]["window"] = json!({
                "history_start": "2024-03-08",
                "start": "2024-03-08",
                "end": "2024-07-08"
            });
            let mut request: EngineRequestV2 =
                serde_json::from_value(value).expect("F2D4B2 explicit policy request");
            request.request_hash = request.computed_hash().expect("F2D4B2 request hash");
            request
        };
        let mut no_reference = xm2a_asof_request(&sealed);
        xm2d_add_fixture_selection_specs(&mut no_reference);
        no_reference.request_id = "f2d4b2-no-reference".to_string();
        no_reference.strategy.base_strategy_id = "f2d4b2-no-reference".to_string();
        no_reference.strategy.strategy_id = "f2d4b2-no-reference:single_backtest:fixed".to_string();
        no_reference = with_explicit_policy(no_reference);
        let mut required_reference = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut required_reference);
        required_reference.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        required_reference.request_id = "f2d4b2-required-reference".to_string();
        required_reference.strategy.base_strategy_id = "f2d4b2-required-reference".to_string();
        required_reference.strategy.strategy_id =
            "f2d4b2-required-reference:single_backtest:fixed".to_string();
        required_reference = with_explicit_policy(required_reference);
        let result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: vec![no_reference.clone(), required_reference.clone()],
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("B2 compatible candidates should execute on one common grid");
        assert_eq!(result["execution_mode"], "grouped");
        let candidates = result["result"]["results"]
            .as_array()
            .expect("B2 grouped candidates");
        assert_eq!(candidates.len(), 2);
        for candidate in candidates {
            assert_eq!(
                candidate["summary"]["events"]
                    .as_array()
                    .expect("B2 candidate events")
                    .iter()
                    .map(|row| row["date"].as_str().expect("B2 event date"))
                    .collect::<Vec<_>>(),
                vec!["2024-03-11", "2024-07-03", "2024-07-05"]
            );
            assert!(candidate.get("effective_scoring_context.v1").is_some());
        }
        let context_by_id = candidates
            .iter()
            .map(|candidate| {
                (
                    candidate["candidate_id"].as_str().expect("B2 candidate id"),
                    &candidate["effective_scoring_context.v1"],
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            context_by_id["f2d4b2-no-reference:single_backtest:fixed"]["request_hash"],
            no_reference.request_hash
        );
        assert_eq!(
            context_by_id["f2d4b2-required-reference:single_backtest:fixed"]["request_hash"],
            required_reference.request_hash
        );
        let no_reference_context = context_by_id["f2d4b2-no-reference:single_backtest:fixed"];
        let required_reference_context =
            context_by_id["f2d4b2-required-reference:single_backtest:fixed"];
        for context in [no_reference_context, required_reference_context] {
            assert_eq!(context["common_effective_score_start"], "2024-03-11");
            assert_eq!(context["common_effective_score_end"], "2024-07-05");
            assert_eq!(context["effective_score_start"], "2024-03-11");
            assert_eq!(context["effective_score_end"], "2024-07-05");
            assert_eq!(
                context["batch_plan_hash"],
                no_reference_context["batch_plan_hash"]
            );
        }
        assert_eq!(
            no_reference_context["candidate_proposed_score_start"],
            "2024-03-08"
        );
        assert_eq!(
            no_reference_context["candidate_proposed_score_end"],
            "2024-07-08"
        );
        assert_eq!(
            required_reference_context["candidate_proposed_score_start"],
            "2024-03-11"
        );
        assert_eq!(
            required_reference_context["candidate_proposed_score_end"],
            "2024-07-05"
        );
        assert_eq!(result["source_domain_cache"]["unique_plan_count"], 2);
        for candidate in candidates {
            assert_eq!(
                candidate["projection_admission"]["strict_coverage_status"],
                "unverified_expectations"
            );
        }
        let reverse_result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: vec![required_reference.clone(), no_reference.clone()],
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("B2 reverse input order should execute");
        let reverse_candidates = reverse_result["result"]["results"]
            .as_array()
            .expect("B2 reverse candidates")
            .iter()
            .map(|candidate| {
                (
                    candidate["candidate_id"].as_str().expect("B2 reverse id"),
                    candidate,
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        for candidate_id in [
            "f2d4b2-no-reference:single_backtest:fixed",
            "f2d4b2-required-reference:single_backtest:fixed",
        ] {
            assert_eq!(
                reverse_candidates[candidate_id]["summary"]["events"],
                context_by_id[candidate_id]
                    .as_object()
                    .and_then(|_| {
                        candidates
                            .iter()
                            .find(|candidate| candidate["candidate_id"] == candidate_id)
                    })
                    .expect("B2 forward candidate")["summary"]["events"]
            );
            assert_eq!(
                reverse_candidates[candidate_id]["effective_scoring_context.v1"]["batch_plan_hash"],
                no_reference_context["batch_plan_hash"]
            );
        }
        let mut prehistory_no_reference_value =
            serde_json::to_value(&no_reference).expect("B2 prehistory no-reference value");
        prehistory_no_reference_value["data_requirements"]["evaluation_policy"]["start_mode"] =
            json!("prehistory");
        prehistory_no_reference_value["workflow"]["window"]["history_start"] = json!("2024-03-08");
        prehistory_no_reference_value["strategy"]["decision_plan"]["computed_fields"] = json!([]);
        prehistory_no_reference_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
            json!("close");
        prehistory_no_reference_value["strategy"]["decision_plan"]["selection"]["eligible"] =
            json!({"field": "close", "op": "gt", "right": 0.0});
        let mut prehistory_no_reference: EngineRequestV2 =
            serde_json::from_value(prehistory_no_reference_value)
                .expect("B2 prehistory no-reference request");
        prehistory_no_reference.request_hash = prehistory_no_reference
            .computed_hash()
            .expect("B2 prehistory no-reference hash");
        let mut prehistory_required_value =
            serde_json::to_value(&required_reference).expect("B2 prehistory required value");
        prehistory_required_value["data_requirements"]["evaluation_policy"]["start_mode"] =
            json!("prehistory");
        prehistory_required_value["workflow"]["window"]["history_start"] = json!("2024-03-01");
        prehistory_required_value["strategy"]["decision_plan"]["computed_fields"] = json!([]);
        prehistory_required_value["strategy"]["decision_plan"]["selection"]["rank_by"] =
            json!("close");
        prehistory_required_value["strategy"]["decision_plan"]["selection"]["eligible"] =
            json!({"field": "close", "op": "gt", "right": 0.0});
        let mut prehistory_required: EngineRequestV2 =
            serde_json::from_value(prehistory_required_value)
                .expect("B2 prehistory required request");
        prehistory_required.request_hash = prehistory_required
            .computed_hash()
            .expect("B2 prehistory required hash");
        let prehistory_result =
            execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
                engine_requests: vec![prehistory_no_reference.clone(), prehistory_required.clone()],
                market_data_bundle: sealed.clone(),
                market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: None,
                artifact_run_id: None,
                result_materialization: ResultMaterializationV1::Full,
                workload_plan: None,
            })
            .expect("B2 prehistory candidates should execute on one common grid");
        let prehistory_candidates = prehistory_result["result"]["results"]
            .as_array()
            .expect("B2 prehistory candidates");
        assert_eq!(prehistory_candidates.len(), 2);
        for candidate in prehistory_candidates {
            assert_eq!(
                candidate["effective_scoring_context.v1"]["mode"],
                "prehistory"
            );
            assert_eq!(
                candidate["effective_scoring_context.v1"]["effective_score_start"],
                "2024-03-08"
            );
            assert_eq!(
                candidate["effective_scoring_context.v1"]["effective_score_end"],
                "2024-07-08"
            );
            assert_eq!(
                candidate["summary"]["events"]
                    .as_array()
                    .expect("B2 prehistory events")
                    .iter()
                    .map(|row| row["date"].as_str().expect("B2 prehistory date"))
                    .collect::<Vec<_>>(),
                vec![
                    "2024-03-08",
                    "2024-03-11",
                    "2024-07-03",
                    "2024-07-05",
                    "2024-07-08",
                ]
            );
        }
        let prehistory_contexts = prehistory_candidates
            .iter()
            .map(|candidate| {
                (
                    candidate["candidate_id"]
                        .as_str()
                        .expect("B2 prehistory id"),
                    &candidate["effective_scoring_context.v1"],
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(
            prehistory_contexts["f2d4b2-no-reference:single_backtest:fixed"]["history_start"],
            "2024-03-08"
        );
        assert_eq!(
            prehistory_contexts["f2d4b2-required-reference:single_backtest:fixed"]["history_start"],
            "2024-03-01"
        );
        assert_ne!(
            prehistory_contexts["f2d4b2-no-reference:single_backtest:fixed"]["request_hash"],
            no_reference_context["request_hash"]
        );
        assert_eq!(
            prehistory_result["source_domain_cache"]["unique_plan_count"],
            2
        );

        let mixed_result = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: vec![no_reference.clone(), prehistory_required],
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect("B2 mixed cold/prehistory candidates should share one common grid");
        let mixed_candidates = mixed_result["result"]["results"]
            .as_array()
            .expect("B2 mixed candidates");
        assert_eq!(mixed_candidates.len(), 2);
        let mixed_contexts = mixed_candidates
            .iter()
            .map(|candidate| {
                (
                    candidate["candidate_id"].as_str().expect("B2 mixed id"),
                    json!([
                        candidate["effective_scoring_context.v1"].clone(),
                        candidate["summary"]["events"].clone()
                    ]),
                )
            })
            .collect::<std::collections::BTreeMap<_, _>>();
        let mixed_cold = &mixed_contexts["f2d4b2-no-reference:single_backtest:fixed"];
        let mixed_prehistory = &mixed_contexts["f2d4b2-required-reference:single_backtest:fixed"];
        for candidate in mixed_contexts.values() {
            assert_eq!(
                candidate[1]
                    .as_array()
                    .expect("B2 mixed events")
                    .iter()
                    .map(|row| row["date"].as_str().expect("B2 mixed date"))
                    .collect::<Vec<_>>(),
                vec![
                    "2024-03-08",
                    "2024-03-11",
                    "2024-07-03",
                    "2024-07-05",
                    "2024-07-08",
                ]
            );
            assert_eq!(candidate[0]["common_effective_score_start"], "2024-03-08");
            assert_eq!(candidate[0]["common_effective_score_end"], "2024-07-08");
        }
        assert_eq!(mixed_cold[0]["mode"], "cold_start");
        assert_eq!(mixed_prehistory[0]["mode"], "prehistory");
        assert_eq!(
            mixed_cold[0]["batch_plan_hash"],
            mixed_prehistory[0]["batch_plan_hash"]
        );
        assert_eq!(mixed_result["source_domain_cache"]["unique_plan_count"], 2);

        let mut same_role_cold_value =
            serde_json::to_value(&prehistory_no_reference).expect("B2 same-role cold value");
        same_role_cold_value["data_requirements"]["evaluation_policy"]["start_mode"] =
            json!("cold_start");
        same_role_cold_value["workflow"]["window"]["history_start"] = json!("2024-03-08");
        let mut same_role_cold: EngineRequestV2 =
            serde_json::from_value(same_role_cold_value).expect("B2 same-role cold request");
        same_role_cold.request_hash = same_role_cold
            .computed_hash()
            .expect("B2 same-role cold hash");
        same_role_cold.request_id = "f2d4b2-same-role-cold".to_string();
        same_role_cold.strategy.base_strategy_id = "f2d4b2-same-role-cold".to_string();
        same_role_cold.strategy.strategy_id =
            "f2d4b2-same-role-cold:single_backtest:fixed".to_string();
        same_role_cold.request_hash = same_role_cold
            .computed_hash()
            .expect("B2 same-role cold renamed hash");
        prehistory_no_reference.request_id = "f2d4b2-same-role-prehistory".to_string();
        prehistory_no_reference.strategy.base_strategy_id =
            "f2d4b2-same-role-prehistory".to_string();
        prehistory_no_reference.strategy.strategy_id =
            "f2d4b2-same-role-prehistory:single_backtest:fixed".to_string();
        prehistory_no_reference.request_hash = prehistory_no_reference
            .computed_hash()
            .expect("B2 same-role prehistory renamed hash");
        let same_role_result =
            execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
                engine_requests: vec![same_role_cold, prehistory_no_reference],
                market_data_bundle: sealed,
                market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: None,
                artifact_run_id: None,
                result_materialization: ResultMaterializationV1::Full,
                workload_plan: None,
            })
            .expect("B2 same-role cold/prehistory candidates should share one common grid");
        let same_role_candidates = same_role_result["result"]["results"]
            .as_array()
            .expect("B2 same-role candidates");
        assert_eq!(same_role_candidates.len(), 2);
        let same_role_plan_hashes = same_role_candidates
            .iter()
            .map(|candidate| candidate["effective_scoring_context.v1"]["batch_plan_hash"].clone())
            .collect::<Vec<_>>();
        assert_eq!(same_role_plan_hashes[0], same_role_plan_hashes[1]);
        for candidate in same_role_candidates {
            assert_eq!(
                candidate["summary"]["events"]
                    .as_array()
                    .expect("B2 same-role events")
                    .iter()
                    .map(|row| row["date"].as_str().expect("B2 same-role date"))
                    .collect::<Vec<_>>(),
                vec![
                    "2024-03-08",
                    "2024-03-11",
                    "2024-07-03",
                    "2024-07-05",
                    "2024-07-08",
                ]
            );
        }
    }

    #[test]
    fn f2d4a_real_v3_single_empty_required_overlap_rejects_before_accounting() {
        let ingress = xm2a_raw_ingress();
        let output = tempfile::tempdir().expect("F2D4A empty output");
        let mut manifest = xm2a_asof_manifest();
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "PT1S",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "PT1S",
        );
        let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request.request_hash = request.computed_hash().expect("F2D4A empty request hash");
        let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request,
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("f2d4a-empty".to_string()),
        })
        .expect_err("empty required overlap must reject before V3 accounting");
        assert!(error
            .to_string()
            .contains("projection_empty_required_overlap"));
        assert!(std::fs::read_dir(output.path())
            .expect("empty artifact output")
            .next()
            .is_none());
    }

    #[test]
    fn f2d4a_real_v3_single_boundary_trim_rejects_with_requested_and_proposed_bounds() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open + 1_000_000_000,
                second_open - 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("F2D4A trim XNYS session table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P2D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P2D",
        );
        let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request.request_hash = request.computed_hash().expect("F2D4A trim request hash");
        let error = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request,
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
        })
        .expect_err("temporary boundary trim must reject actual V3 execution");
        let text = error.to_string();
        assert!(
            text.contains("projection_effective_window_required"),
            "{text}"
        );
        assert!(text.contains("requested=2024-03-08..2024-07-08"), "{text}");
        assert!(text.contains("proposed=2024-03-11..2024-07-05"), "{text}");
    }

    #[test]
    fn f2d4b1_single_effective_window_executes_without_mutating_request_identity() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open + 1_000_000_000,
                second_open - 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-08T13:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("F2D4B1 XNYS session table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P2D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P2D",
        );
        let (_seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut request = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut request);
        request.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        request
            .strategy
            .decision_plan
            .computed_fields
            .retain(|field| field["name"] == "reference_sma2");
        request
            .strategy
            .decision_plan
            .selection
            .as_object_mut()
            .expect("B1 selection object")
            .remove("eligible");
        request.strategy.decision_plan.selection["eligible"] = json!({
            "field": "reference_sma2",
            "op": "gt",
            "right": 0.0
        });
        let mut request_value = serde_json::to_value(&request).expect("F2D4B1 request value");
        request_value["data_requirements"]["evaluation_policy"] = json!({
            "contract_version": "evaluation-policy.v1",
            "start_mode": "cold_start"
        });
        request_value["workflow"]["window"] = json!({
            "history_start": "2024-03-08",
            "start": "2024-03-08",
            "end": "2024-07-08"
        });
        request = serde_json::from_value(request_value).expect("F2D4B1 policy request");
        request.request_hash = request.computed_hash().expect("F2D4B1 request hash");
        let original_request_hash = request.request_hash.clone();
        let result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: request.clone(),
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
        })
        .expect("supported single effective window should execute");
        let candidate = &result["results"][0];
        assert_eq!(
            candidate["execution_identity"]["engine_request_hash"],
            original_request_hash
        );
        let daily_dates = candidate["summary"]["events"]
            .as_array()
            .expect("B1 daily output")
            .iter()
            .map(|row| row["date"].as_str().expect("B1 daily date"))
            .collect::<Vec<_>>();
        assert_eq!(daily_dates, vec!["2024-03-11", "2024-07-03", "2024-07-05"]);
        assert_eq!(
            candidate["summary"]["result_tables"]["equity_curve"]
                .as_array()
                .expect("B1 equity output")
                .len(),
            3
        );
        assert_eq!(
            candidate["summary"]["events"][0]["selected_indices"],
            json!([])
        );
        let cold_equity = candidate["summary"]["result_tables"]["equity_curve"]
            .as_array()
            .expect("B1 cold equity rows");
        assert!(cold_equity.iter().all(|row| {
            row["Time"]
                .as_str()
                .expect("B1 cold equity time")
                .starts_with("2024-")
        }));
        assert_eq!(cold_equity[0]["Trade_cost"], json!(0.0));
        assert_eq!(cold_equity[0]["Borrow_cost"], json!(0.0));
        assert_eq!(cold_equity[0]["Equity_value"], json!(100.0));
        let context = &candidate["effective_scoring_context.v1"];
        assert_eq!(context["schema_version"], "effective_scoring_context.v1");
        assert_eq!(context["request_hash"], original_request_hash);
        assert_eq!(context["requested_start"], "2024-03-08");
        assert_eq!(context["requested_end"], "2024-07-08");
        assert_eq!(context["effective_score_start"], "2024-03-11");
        assert_eq!(context["effective_score_end"], "2024-07-05");
        assert_eq!(context["mode"], "cold_start");
        assert_eq!(context["computation_start"], "2024-03-11");
        let mut prehistory_value =
            serde_json::to_value(&request).expect("B1 prehistory request value");
        prehistory_value["data_requirements"]["evaluation_policy"]["start_mode"] =
            json!("prehistory");
        let mut prehistory_request: EngineRequestV2 =
            serde_json::from_value(prehistory_value).expect("B1 prehistory policy request");
        prehistory_request.request_hash = prehistory_request
            .computed_hash()
            .expect("B1 prehistory request hash");
        let prehistory_hash = prehistory_request.request_hash.clone();
        let prehistory_result = execute_engine_request_v3(EngineRequestExecutionV3Input {
            engine_request: prehistory_request,
            market_data_bundle: sealed.clone(),
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
        })
        .expect("B1 prehistory effective window should execute");
        let prehistory_candidate = &prehistory_result["results"][0];
        let prehistory_context = &prehistory_candidate["effective_scoring_context.v1"];
        assert_eq!(
            prehistory_candidate["execution_identity"]["engine_request_hash"],
            prehistory_hash
        );
        assert_eq!(prehistory_context["mode"], "prehistory");
        assert_eq!(prehistory_context["history_start"], "2024-03-08");
        assert_eq!(prehistory_context["computation_start"], "2024-03-08");
        let prehistory_dates = prehistory_candidate["summary"]["events"]
            .as_array()
            .expect("B1 prehistory daily output")
            .iter()
            .map(|row| row["date"].as_str().expect("B1 prehistory date"))
            .collect::<Vec<_>>();
        assert_eq!(
            prehistory_dates,
            vec!["2024-03-11", "2024-07-03", "2024-07-05"]
        );
        let prehistory_equity = prehistory_candidate["summary"]["result_tables"]["equity_curve"]
            .as_array()
            .expect("B1 prehistory equity rows");
        assert!(prehistory_equity.iter().all(|row| {
            row["Time"]
                .as_str()
                .expect("B1 prehistory equity time")
                .starts_with("2024-")
        }));
        assert_eq!(
            prehistory_candidate["summary"]["result_tables"]["equity_curve"]
                .as_array()
                .expect("B1 prehistory equity output")
                .len(),
            3
        );
        let batch_error = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: vec![request],
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: None,
            artifact_run_id: None,
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect_err("B1 must not loosen batch trim admission");
        assert!(
            batch_error
                .to_string()
                .contains("projection_effective_window_required"),
            "{batch_error}"
        );
    }

    #[test]
    fn f2d4a_real_v3_batch_invalid_candidate_rejects_before_any_accounting() {
        let ingress = xm2a_raw_ingress();
        xm2d_write_five_destination_ingress(&ingress);
        let first_open = parse_utc_nanos("2024-03-08T14:30:00Z").expect("first open");
        let second_open = parse_utc_nanos("2024-03-11T13:30:00Z").expect("second open");
        xm2a_set_reference_available_times(
            &ingress,
            &[
                first_open - 1_000_000_000,
                second_open + 1_000_000_000,
                parse_utc_nanos("2024-07-03T06:30:01Z").expect("third available"),
                parse_utc_nanos("2024-07-04T06:30:01Z").expect("fourth available"),
                parse_utc_nanos("2024-07-05T06:30:01Z").expect("fifth available"),
            ],
        );
        let mut manifest = xm2a_asof_manifest();
        manifest.tables.execution_rows.row_count = 5;
        manifest
            .tables
            .session_windows
            .get_mut("XNYS")
            .expect("F2D4A batch XNYS session table")
            .row_count = 5;
        xm2a_use_explicit_reference_availability(&mut manifest);
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].availability_identity,
            "P1D",
        );
        xm2a_set_max_age(
            &mut manifest.reference_streams[0].feature_identity.availability,
            "P1D",
        );
        let (seal_output, sealed, bundle_root) = xm2d_seal_asof_manifest(manifest, &ingress);
        let mut valid = xm2a_asof_request(&sealed);
        xm2d_add_fixture_selection_specs(&mut valid);
        valid.request_id = "f2d4a-batch-valid".to_string();
        valid.strategy.base_strategy_id = "f2d4a-batch-valid".to_string();
        valid.strategy.strategy_id = "f2d4a-batch-valid:single_backtest:fixed".to_string();
        valid.request_hash = valid
            .computed_hash()
            .expect("F2D4A valid batch request hash");
        let mut invalid = xm2a_asof_request_with_sma2(&sealed);
        xm2d_add_fixture_selection_specs(&mut invalid);
        invalid.strategy.decision_plan.selection["rank_by"] = "reference_sma2".into();
        invalid.request_id = "f2d4a-batch-invalid".to_string();
        invalid.strategy.base_strategy_id = "f2d4a-batch-invalid".to_string();
        invalid.strategy.strategy_id = "f2d4a-batch-invalid:single_backtest:fixed".to_string();
        invalid.request_hash = invalid
            .computed_hash()
            .expect("F2D4A invalid batch request hash");
        let artifact_output = tempfile::tempdir().expect("F2D4A invalid batch output");
        let error = execute_engine_request_batch_v3(EngineRequestBatchExecutionV3Input {
            candidate_artifact_run_ids: None,
            engine_requests: vec![valid, invalid],
            market_data_bundle: sealed,
            market_data_bundle_root: bundle_root.to_string_lossy().into_owned(),
            artifact_output_dir: Some(artifact_output.path().to_string_lossy().into_owned()),
            artifact_run_id: Some("f2d4a-invalid-batch".to_string()),
            result_materialization: ResultMaterializationV1::Full,
            workload_plan: None,
        })
        .expect_err("invalid batch candidate must reject before accounting");
        assert!(error
            .to_string()
            .contains("projection_required_internal_gap"));
        assert!(std::fs::read_dir(artifact_output.path())
            .expect("invalid batch artifact output")
            .next()
            .is_none());
        drop(seal_output);
    }
}
