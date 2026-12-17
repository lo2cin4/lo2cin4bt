//! Rust-owned runtime view for the sealed market-data v3 contract.
//!
//! This is an in-memory consumer view only. It never writes a v2 manifest or
//! artifact, and it is constructed after the v3 bundle has been validated. It
//! exists so the established accounting kernels can consume the canonical
//! long-form rows without moving validation, sorting, deduplication, or
//! fallback behaviour back into Python.

use crate::arrow_table::{ArrowColumn, ArrowTable, StringColumn, IntColumn};
use arrow_schema::{DataType, TimeUnit};
#[cfg(test)]
use crate::arrow_table::df;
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
use arrow_array::{RecordBatch, builder::StringBuilder};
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

type RuntimeWideTables = BTreeMap<&'static str, ArrowTable>;
type RuntimeExecutionFrames = (usize, ArrowTable, RuntimeWideTables);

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
    frame: ArrowTable,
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
    pub frame: Option<ArrowTable>,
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
                if column.null_flags().enumerate().any(|(row, is_null)| is_null && !skipped_first_rows.contains(&row)) {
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
        &request.data_requirements.symbols,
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
    frames: BTreeMap<String, Vec<ArrowTable>>,
    retained_bytes: usize,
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
            retained_bytes: 0,
            spill_files: BTreeMap::new(),
            spill_storage: None,
            next_spill_sequence: 0,
            retained_byte_budget: retained_source_byte_budget(),
            control: None,
            validated_rows: 0,
            fanout: None,
        }
    }

    fn spill(&mut self, table_id: &str, frame: ArrowTable) -> Result<(), String> {
        if self.spill_storage.is_none() {
            self.spill_storage = Some(Arc::new(ReplaySpillStorage::new()?));
        }
        let path = self
            .spill_storage
            .as_ref()
            .unwrap()
            .write(self.next_spill_sequence, &frame)?;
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

    fn retain_validated_frame(&mut self, table_id: &str, frame: ArrowTable) -> Result<(), String> {
        self.checkpoint()?;
        let bytes = frame.estimated_size();
        if bytes > RETAINED_SOURCE_BYTE_BUDGET || frame.width() > 256 {
            return Err("runtime_source_resource_error: source batch exceeds transient byte or column budget".into());
        }
        if self.spill_storage.is_some()
            || self.retained_bytes.checked_add(bytes).is_none_or(|total| total > self.retained_byte_budget)
        {
            // Spilled buffers stay mapped through the prepared bundle's scratch lease.
            for (id, buffered) in std::mem::take(&mut self.frames) {
                self.checkpoint()?;
                self.spill(&id, ArrowTable::stack(buffered)?)?;
            }
            self.retained_bytes = 0;
            self.spill(table_id, frame)?;
        } else {
            self.frames.entry(table_id.to_string()).or_default().push(frame);
            self.retained_bytes += bytes;
        }
        self.checkpoint()
    }

    fn take(&mut self, table_id: &str) -> Result<ArrowTable, String> {
        let frames = if let Some(paths) = self.spill_files.remove(table_id) {
            paths.into_iter().map(|path| {
                self.checkpoint()?;
                read_mapped_source_block(&path)
            }).collect::<Result<_, _>>()?
        } else {
            let frames = self.frames.remove(table_id)
                .ok_or_else(|| format!("v3 runtime replay did not provide table: {table_id}"))?;
            self.retained_bytes -= frames.iter().map(ArrowTable::estimated_size).sum::<usize>();
            frames
        };
        ArrowTable::stack(frames)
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
            let frame = ArrowTable::from_batch(batch);
            self.retain_validated_frame(&spec.table_id, frame)?;
        }
        self.validated_rows += batch.num_rows();
        if let Some(control) = self.control {
            (control.progress)(&spec.table_id, self.validated_rows);
        }
        Ok(())
    }
}

fn empty_frame_for_table(spec: &TableSpec) -> Result<ArrowTable, String> {
    let columns = spec
        .ordered_fields
        .iter()
        .map(|field| {
            let data_type = match field.arrow_type.as_str() {
                "utf8" => DataType::Utf8,
                "timestamp_ns_utc" => {
                    DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
                }
                "float64" => DataType::Float64,
                "int64" => DataType::Int64,
                "bool" => DataType::Boolean,
                other => return Err(format!("unsupported empty table Arrow type: {other}")),
            };
            Ok(ArrowColumn::from_array(&field.name, arrow_array::new_empty_array(&data_type)))
        })
        .collect::<Result<Vec<ArrowColumn>, String>>()?;
    ArrowTable::new(0, columns).map_err(|error| error.to_string())
}

fn string_values(frame: &ArrowTable, name: &str) -> Result<Vec<String>, String> {
    let values = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::Utf8)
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
fn reference_string_column(frame: &ArrowTable, name: &str) -> Result<ArrowColumn, String> {
    let column = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::Utf8)
        .map_err(|error| error.to_string())?;
    let values = column.str().map_err(|error| error.to_string())?;
    if values.null_count() != 0 {
        return Err(format!("{name} contains null"));
    }
    Ok(column)
}

fn reference_timestamp_column(frame: &ArrowTable, name: &str) -> Result<ArrowColumn, String> {
    let source = frame.column(name).map_err(|error| error.to_string())?;
    if !matches!(source.dtype(), DataType::Timestamp(TimeUnit::Nanosecond, timezone)
        if timezone.as_deref().is_none_or(|zone| zone == "UTC"))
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

fn timestamp_strings(frame: &ArrowTable, name: &str) -> Result<Vec<String>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    let valid = match column.dtype() {
        DataType::Timestamp(TimeUnit::Nanosecond, timezone) => {
            timezone.as_deref().is_none_or(|zone| zone == "UTC")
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
fn float_values(frame: &ArrowTable, name: &str) -> Result<Vec<f64>, String> {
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

fn backed_float_values(frame: &ArrowTable, name: &str) -> Result<StoredField, String> {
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

fn session_windows_from_frame(frame: &ArrowTable) -> Result<Vec<MarketDataSessionWindowV2>, String> {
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
    source: &ArrowTable,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
) -> Result<RuntimeExecutionFrames, String> {
    build_execution_frames_controlled(source, symbols, execution, sessions, None, None, None)
}

fn build_execution_frames_controlled(
    source: &ArrowTable,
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
            .map(|chunk| chunk.values().as_ref()),
    );
    let available = NumericChunks::new(
        available_values
            .downcast_iter()
            .map(|chunk| chunk.values().as_ref()),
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
            .then(|| StringBuilder::with_capacity(block_len, block_len.saturating_mul(30)));
        let mut timeline_close = event_is_open
            .then(|| StringBuilder::with_capacity(block_len, block_len.saturating_mul(30)));
        let mut timeline_available = (!available_is_event)
            .then(|| StringBuilder::with_capacity(block_len, block_len.saturating_mul(30)));
        let mut timeline_labels = StringBuilder::with_capacity(block_len, block_len.saturating_mul(30));
        let mut event_text = StringBuilder::with_capacity(block_len, block_len.saturating_mul(30));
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
        let renamed = |column: &ArrowColumn, name: &str| {
            let mut shared = column.clone();
            shared.rename(name);
            shared
        };
        let event_column = ArrowColumn::from_array("event_timestamp", Arc::new(event_text.finish()));
        let label_column = ArrowColumn::from_array("session_label", Arc::new(timeline_labels.finish()));
        let time_column = renamed(
            if execution.row_key_kind == MarketDataIndexKind::SessionLabel {
                &label_column
            } else {
                &event_column
            },
            "Time",
        );
        let open_column = timeline_open
            .map(|mut builder| ArrowColumn::from_array("bar_open_timestamp", Arc::new(builder.finish())))
            .unwrap_or_else(|| renamed(&event_column, "bar_open_timestamp"));
        let close_column = timeline_close
            .map(|mut builder| ArrowColumn::from_array("bar_close_timestamp", Arc::new(builder.finish())))
            .unwrap_or_else(|| renamed(&event_column, "bar_close_timestamp"));
        let available_column = timeline_available
            .map(|mut builder| ArrowColumn::from_array("available_timestamp", Arc::new(builder.finish())))
            .unwrap_or_else(|| renamed(&event_column, "available_timestamp"));
        let mut timeline = ArrowTable::new(
            block_len,
            vec![
                time_column.clone(),
                ArrowColumn::from_values(
                    "external_execution_sequence",
                    (block_start as u64..block_end as u64).collect::<Vec<_>>(),
                ),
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
                timeline.with_column(ArrowColumn::from_values(&format!("available_ns:{symbol}"), clocks))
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
                .map(|chunk| chunk.values().as_ref()),
        );
        if contiguous_spans.len() == symbols.len() {
            let mut columns = vec![time_column.clone()];
            for symbol in symbols {
                let offset = contiguous_spans[symbol.as_str()];
                let mut shared = column.slice(offset, row_count);
                shared.rename(symbol);
                columns.push(shared);
            }
            tables.insert(
                name,
                ArrowTable::new(row_count, columns).map_err(|error| error.to_string())?,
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
            let mut columns: Vec<ArrowColumn> = Vec::with_capacity(symbols.len());
            for symbol in symbols {
                if let Some(&start) = contiguous_spans.get(symbol.as_str()) {
                    let offset = start + start_row;
                    let mut shared = column.slice(offset, length);
                    shared.rename(symbol);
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
                columns.push(ArrowColumn::from_values(symbol, values_for_symbol));
            }
            price_sink.push(ArrowTable::new(length, columns).map_err(|error| error.to_string())?)?;
        }
        let frame = price_sink.finish()?;
        let mut columns = vec![time_column.clone()];
        columns.extend(frame.columns().iter().cloned());
        tables.insert(
            name,
            ArrowTable::new(row_count, columns).map_err(|error| error.to_string())?,
        );
    }

    Ok((row_count, timeline, tables))
}

#[derive(Clone)]
struct ExecutionCoverageSourceColumns {
    row_ids: ArrowColumn,
    events: ArrowColumn,
    available: ArrowColumn,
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
    source: &ArrowTable,
    timeline: &ArrowTable,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
) -> Result<ExecutionCoverageFacts, String> {
    // Validate every column before filtering symbols. Retain Arrow owners while
    // borrowing strings and native clocks instead of full-history text scratch.
    build_execution_coverage_facts_controlled(source, timeline, symbols, execution, sessions, None)
}

fn build_execution_coverage_facts_controlled(
    source: &ArrowTable,
    timeline: &ArrowTable,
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
    source_ids: &'data StringColumn,
    sessions: &'data StringColumn,
    events: &'data IntColumn,
    available: &'data IntColumn,
}

impl<'data> ReferenceRowIndex<'data> {
    fn new(
        feature_id: &'data str,
        source_ids: &'data StringColumn,
        sessions: &'data StringColumn,
        events: &'data IntColumn,
        available: &'data IntColumn,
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
        source_ids: &'data StringColumn,
        sessions: &'data StringColumn,
        events: &'data IntColumn,
        available: &'data IntColumn,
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
    session_labels: &StringColumn,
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

fn optional_string_values(frame: &ArrowTable, name: &str) -> Result<Vec<Option<String>>, String> {
    let values = frame
        .column(name)
        .map_err(|error| error.to_string())?
        .cast(&DataType::Utf8)
        .map_err(|error| error.to_string())?;
    Ok(values
        .str()
        .map_err(|error| error.to_string())?
        .iter()
        .map(|value| value.map(str::to_string))
        .collect())
}

fn bool_values(frame: &ArrowTable, name: &str) -> Result<Vec<bool>, String> {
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
    frame: &ArrowTable,
    name: &str,
) -> Result<Vec<Option<String>>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    let valid = matches!(
        column.dtype(),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone)
            if timezone.as_deref().is_none_or(|zone| zone == "UTC")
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
    frame: &ArrowTable,
    name: &str,
) -> Result<Vec<Option<String>>, String> {
    let column = frame.column(name).map_err(|error| error.to_string())?;
    if matches!(
        column.dtype(),
        DataType::Timestamp(TimeUnit::Nanosecond, timezone)
            if timezone.as_deref().is_none_or(|zone| zone == "UTC")
    ) {
        return optional_timestamp_strings(frame, name);
    }
    if matches!(column.dtype(), DataType::Utf8) {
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
    execution_times: ArrowColumn,
    first_execution_session: Option<String>,
    destination_row_indices: DestinationSessionIndex,
    sessions: HashMap<String, MarketDataSessionWindowV2>,
    source_sessions: HashMap<String, Vec<String>>,
    mappings_by_feature: HashMap<String, Vec<EligibilityMappingEvidence>>,
}

fn build_reference_projection_context_with_observer<O: ProjectionOperationObserver>(
    eligibility_mapping: &ArrowTable,
    execution_timeline: &ArrowTable,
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
        .cast(&DataType::Utf8)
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
    eligibility_mapping: &ArrowTable,
    execution_timeline: &ArrowTable,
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
    available_timestamps: &IntColumn,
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
    available_timestamps: &IntColumn,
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
    source_session_labels: &StringColumn,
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
) -> Result<BTreeMap<String, ArrowTable>, String> {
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
        let ids: ArrowColumn = ArrowColumn::from_values(
            "source_row_id",
            evidence
                .clone()
                .map(|mapping| mapping.map(|mapping| mapping.source_row_id.as_str()))
                .collect::<Vec<_>>(),
        );
        let events: ArrowColumn = ArrowColumn::from_values(
            "event_timestamp",
            evidence
                .clone()
                .map(|mapping| mapping.map(|mapping| mapping.selected_event_timestamp.as_str()))
                .collect::<Vec<_>>(),
        );
        let available: ArrowColumn = ArrowColumn::from_values(
            "available_timestamp",
            evidence
                .map(|mapping| mapping.map(|mapping| mapping.selected_available_timestamp.as_str()))
                .collect::<Vec<_>>(),
        );
        let eligible: ArrowColumn = ArrowColumn::from_values(
            &eligibility_scratch_name,
            projected_eligible[start..end].to_vec(),
        );
        let mut columns = vec![
            context.execution_times.slice(start, end - start),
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
            columns.push(ArrowColumn::from_values(name, output));
        }
        sink.push(ArrowTable::new(end - start, columns).map_err(|error| error.to_string())?)?;
    }
    drop(source_fields);
    let combined = sink.finish()?;
    let mut output = BTreeMap::new();
    for name in combined.get_column_names().skip(5) {
        let mut eligible = combined
            .column(&eligibility_scratch_name)
            .map_err(|error| error.to_string())?
            .clone();
        eligible.rename(&format!("{name}__eligible"));
        let frame = ArrowTable::new(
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
) -> Result<BTreeMap<String, ArrowTable>, String> {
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
    source: &ArrowTable,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    specs: &[ComputedFieldSpec],
    seed_context: Option<&EvaluationSeedContext>,
    observer: &mut O,
) -> Result<BTreeMap<String, ArrowTable>, String> {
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
    source: &ArrowTable,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    observer: &mut O,
) -> Result<ArrowTable, String> {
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
    source: &ArrowTable,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
) -> Result<ArrowTable, String> {
    let mut observer = NoopProjectionOperationObserver;
    build_reference_frame_from_context_with_observer(source, reference, context, &mut observer)
}

#[cfg(test)]
fn build_reference_frame(
    source: &ArrowTable,
    eligibility_mapping: &ArrowTable,
    reference: &crate::market_data_kernel::ReferenceStream,
    execution_timeline: &ArrowTable,
    session_windows: &[MarketDataSessionWindowV2],
) -> Result<ArrowTable, String> {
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
mod tests;
