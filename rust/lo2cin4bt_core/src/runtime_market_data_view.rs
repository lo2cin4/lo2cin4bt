//! Rust-owned runtime view for the sealed market-data v3 contract.
//!
//! This is an in-memory consumer view only. It never writes a v2 manifest or
//! artifact, and it is constructed after the v3 bundle has been validated. It
//! exists so the established accounting kernels can consume the canonical
//! long-form rows without moving validation, sorting, deduplication, or
//! fallback behaviour back into Python.

use crate::bar_aggregation::parse_utc_nanos;
use crate::computed_fields::{compute_fields, materialize_computed_field_specs, ComputedFieldSpec};
#[cfg(test)]
use crate::engine_request::MarketDataBundleV2;
use crate::engine_request::{
    parse_external_feature_max_age_ns, BarPriceBasisV1, BarTimestampConventionV1,
    ContractBarSpecV1, ContractBarUnitV1, EngineRequestV2, MarketDataExecutionRoleV2,
    MarketDataExecutionStreamV2, MarketDataExternalSourceKindV2, MarketDataExternalSourceV2,
    MarketDataIndexKind, MarketDataLineageV2, MarketDataOhlcvBindingsV2, MarketDataSessionWindowV2,
    MarketDataTimestampSemanticsV2,
};
use crate::market_data_kernel::{
    reference_is_fresh, replay_market_data_bundle_v3_with_consumer, MarketDataBundleV3,
    MarketDataBundleV3ReplayBatchConsumer, MarketDataBundleV3ReplayInput, TableSpec,
};
use arrow_array::{
    Array, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampNanosecondArray,
};
use arrow_schema::DataType as ArrowDataType;
use polars::prelude::*;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

type RuntimeWideTables = BTreeMap<&'static str, DataFrame>;
type RuntimeExecutionFrames = (Vec<String>, DataFrame, RuntimeWideTables);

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
    projection_context: ReferenceProjectionContext,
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
    reference_materialization: Option<Arc<RuntimeReferenceMaterializationState>>,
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
            reference_materialization: None,
        }
    }

    pub(crate) fn from_v3(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
    ) -> Result<Self, String> {
        let mut counts = RuntimeMarketDataOperationCounts::default();
        let base = Self::from_v3_base_with_counts(request, manifest, bundle_root, &mut counts)?;
        base.materialize_source_domain_fields_with_counts(request, &mut counts)
    }

    pub(crate) fn from_v3_base_with_counts(
        request: &EngineRequestV2,
        manifest: &MarketDataBundleV3,
        bundle_root: &str,
        counts: &mut RuntimeMarketDataOperationCounts,
    ) -> Result<Self, String> {
        validate_v3_reference_identity_binding(request, manifest)?;
        let wanted_table_ids = runtime_table_ids(manifest)?;
        let mut replay_frames = RuntimeReplayFrameCollector::new(wanted_table_ids);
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

        let execution_frame = replay_frames.take(&manifest.tables.execution_rows.table_id)?;
        counts.execution_table_read_count += 1;
        let symbols = manifest.execution_stream.symbols.clone();
        let session_table = manifest
            .tables
            .session_windows
            .get(&manifest.execution_stream.session_window_table)
            .ok_or_else(|| "v3 runtime execution session table is missing".to_string())?;
        let session_frame = replay_frames.take(&session_table.table_id)?;
        counts.session_table_read_count += 1;
        let session_windows = session_windows_from_frame(&session_frame)?;
        let (times, timeline, wide_tables) = build_execution_frames(
            &execution_frame,
            &symbols,
            &execution_stream,
            &session_windows,
        )?;
        if times.is_empty() {
            return Err("v3 runtime execution_rows is empty".to_string());
        }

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
            let table = manifest
                .tables
                .eligibility_mapping
                .as_ref()
                .ok_or_else(|| "v3 runtime eligibility_mapping table is missing".to_string())?;
            let frame = replay_frames.take(&table.table_id)?;
            counts.eligibility_table_read_count += 1;
            Some(frame)
        };
        let reference_projection_context = eligibility_mapping
            .as_ref()
            .map(|mapping| build_reference_projection_context(mapping, &timeline, &session_windows))
            .transpose()?;
        let mut reference_sources = Vec::with_capacity(manifest.reference_streams.len());
        for reference in &manifest.reference_streams {
            let table = manifest
                .tables
                .reference_rows
                .get(&reference.feature_id)
                .ok_or_else(|| {
                    format!(
                        "v3 runtime reference table is missing: {}",
                        reference.feature_id
                    )
                })?;
            let frame = replay_frames.take(&table.table_id)?;
            counts.reference_table_read_count += 1;
            let mut observer = NoopProjectionOperationObserver;
            let feature_frames = build_reference_frames_from_context_with_observer(
                &frame,
                reference,
                reference_projection_context
                    .as_ref()
                    .ok_or_else(|| "v3 runtime eligibility_mapping table is missing".to_string())?,
                &[],
                &mut observer,
            )?;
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

        let reference_materialization = reference_projection_context.map(|projection_context| {
            Arc::new(RuntimeReferenceMaterializationState {
                projection_context,
                sources: reference_sources,
            })
        });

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
            session_windows,
            tables,
            lineage: MarketDataLineageV2 {
                provider: manifest.execution_stream.provider_id.clone(),
                source_hashes,
                point_in_time: true,
                adjustment_policy: adjustment_policy.to_string(),
            },
            reference_materialization,
        })
    }

    pub(crate) fn source_domain_plan_key(
        &self,
        request: &EngineRequestV2,
    ) -> Result<String, String> {
        let specs = materialized_source_domain_specs(request)?;
        serde_json::to_string(&(self.content_hash.as_str(), specs))
            .map_err(|error| format!("v3 runtime source-domain plan key failed: {error}"))
    }

    pub(crate) fn materialize_source_domain_fields_with_counts(
        &self,
        request: &EngineRequestV2,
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
                &state.projection_context,
                &reference_specs,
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

fn runtime_table_ids(manifest: &MarketDataBundleV3) -> Result<BTreeSet<String>, String> {
    let mut ids = BTreeSet::from([manifest.tables.execution_rows.table_id.clone()]);
    let execution_session = manifest
        .tables
        .session_windows
        .get(&manifest.execution_stream.session_window_table)
        .ok_or_else(|| "v3 runtime execution session table is missing".to_string())?;
    ids.insert(execution_session.table_id.clone());
    for reference in &manifest.reference_streams {
        let table = manifest
            .tables
            .reference_rows
            .get(&reference.feature_id)
            .ok_or_else(|| {
                format!(
                    "v3 runtime reference table is missing: {}",
                    reference.feature_id
                )
            })?;
        ids.insert(table.table_id.clone());
    }
    if let Some(table) = &manifest.tables.eligibility_mapping {
        ids.insert(table.table_id.clone());
    }
    Ok(ids)
}

struct RuntimeReplayFrameCollector {
    wanted_table_ids: BTreeSet<String>,
    frames: BTreeMap<String, DataFrame>,
}

impl RuntimeReplayFrameCollector {
    fn new(wanted_table_ids: BTreeSet<String>) -> Self {
        Self {
            wanted_table_ids,
            frames: BTreeMap::new(),
        }
    }

    fn take(&mut self, table_id: &str) -> Result<DataFrame, String> {
        self.frames
            .remove(table_id)
            .ok_or_else(|| format!("v3 runtime replay did not provide table: {table_id}"))
    }
}

impl MarketDataBundleV3ReplayBatchConsumer for RuntimeReplayFrameCollector {
    fn consume_validated_batch(
        &mut self,
        spec: &TableSpec,
        batch: &RecordBatch,
    ) -> Result<(), String> {
        if !self.wanted_table_ids.contains(&spec.table_id) {
            return Ok(());
        }
        let frame = validated_record_batch_to_frame(batch)?;
        if let Some(existing) = self.frames.get_mut(&spec.table_id) {
            existing
                .vstack_mut_owned(frame)
                .map_err(|error| error.to_string())?;
        } else {
            self.frames.insert(spec.table_id.clone(), frame);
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

fn session_windows_from_frame(frame: &DataFrame) -> Result<Vec<MarketDataSessionWindowV2>, String> {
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

fn build_execution_frames(
    source: &DataFrame,
    symbols: &[String],
    execution: &MarketDataExecutionStreamV2,
    sessions: &[MarketDataSessionWindowV2],
) -> Result<RuntimeExecutionFrames, String> {
    let source_symbols = string_values(source, "symbol")?;
    let labels = string_values(source, "session_label")?;
    let events = timestamp_strings(source, "event_timestamp")?;
    let available = timestamp_strings(source, "available_timestamp")?;
    let opens = float_values(source, "open")?;
    let highs = float_values(source, "high")?;
    let lows = float_values(source, "low")?;
    let closes = float_values(source, "close")?;
    let volumes = float_values(source, "volume")?;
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
    let mut row_keys = Vec::new();
    let mut seen = BTreeSet::new();
    let mut per_symbol: BTreeMap<String, BTreeMap<String, usize>> = BTreeMap::new();
    for index in 0..source.height() {
        if !symbols
            .iter()
            .any(|symbol| symbol == &source_symbols[index])
        {
            return Err("v3 runtime execution row has an undeclared symbol".to_string());
        }
        let key = if execution.row_key_kind == MarketDataIndexKind::SessionLabel {
            labels[index].clone()
        } else {
            events[index].clone()
        };
        let slot = per_symbol.entry(source_symbols[index].clone()).or_default();
        if slot.insert(key.clone(), index).is_some() {
            return Err("v3 runtime execution has duplicate symbol/time rows".to_string());
        }
        if seen.insert(key.clone()) {
            row_keys.push(key);
        }
    }
    if per_symbol.len() != symbols.len()
        || per_symbol.values().any(|rows| rows.len() != row_keys.len())
    {
        return Err("v3 runtime execution symbols do not share one complete timeline".to_string());
    }
    let session_map: BTreeMap<_, _> = sessions
        .iter()
        .map(|item| (item.session_label.as_str(), item))
        .collect();
    let mut timeline_open = Vec::with_capacity(row_keys.len());
    let mut timeline_close = Vec::with_capacity(row_keys.len());
    let mut timeline_available = Vec::with_capacity(row_keys.len());
    let mut timeline_labels = Vec::with_capacity(row_keys.len());
    for key in &row_keys {
        let first = symbols
            .first()
            .and_then(|symbol| per_symbol.get(symbol).and_then(|rows| rows.get(key)))
            .ok_or_else(|| "v3 runtime execution timeline is incomplete".to_string())?;
        let event = &events[*first];
        let available_time = &available[*first];
        let label = &labels[*first];
        for symbol in symbols.iter().skip(1) {
            let peer = per_symbol
                .get(symbol)
                .and_then(|rows| rows.get(key))
                .ok_or_else(|| format!("missing {symbol}/{key}"))?;
            if labels[*peer] != *label
                || events[*peer] != *event
                || available[*peer] != *available_time
            {
                return Err(format!(
                    "v3 runtime symbol lifecycle mismatch for {symbol}/{key}"
                ));
            }
        }
        let window = session_map
            .get(label.as_str())
            .ok_or_else(|| format!("missing session window {label}"))?;
        let (open, close) = bar_bounds(event, available_time, execution, window)?;
        timeline_open.push(open);
        timeline_close.push(close);
        timeline_available.push(available_time.clone());
        timeline_labels.push(label.clone());
    }
    let timeline = DataFrame::new(
        row_keys.len(),
        vec![
            Series::new("Time".into(), row_keys.clone()).into(),
            Series::new(
                "external_execution_sequence".into(),
                (0..row_keys.len() as u64).collect::<Vec<_>>(),
            )
            .into(),
            Series::new("bar_open_timestamp".into(), timeline_open).into(),
            Series::new("bar_close_timestamp".into(), timeline_close).into(),
            Series::new("available_timestamp".into(), timeline_available).into(),
            Series::new("session_label".into(), timeline_labels).into(),
        ],
    )
    .map_err(|error| error.to_string())?;
    let mut tables = BTreeMap::new();
    for (name, values) in [
        ("open", &opens),
        ("high", &highs),
        ("low", &lows),
        ("close", &closes),
        ("volume", &volumes),
    ] {
        let mut columns: Vec<Column> = vec![Series::new("Time".into(), row_keys.clone()).into()];
        for symbol in symbols {
            let rows = per_symbol
                .get(symbol)
                .ok_or_else(|| format!("missing symbol {symbol}"))?;
            let values_for_symbol = row_keys
                .iter()
                .map(|key| {
                    rows.get(key)
                        .map(|index| values[*index])
                        .ok_or_else(|| format!("missing {symbol}/{key}"))
                })
                .collect::<Result<Vec<_>, String>>()?;
            columns.push(Series::new(symbol.into(), values_for_symbol).into());
        }
        tables.insert(
            name,
            DataFrame::new(row_keys.len(), columns).map_err(|error| error.to_string())?,
        );
    }
    Ok((row_keys, timeline, tables))
}

#[derive(Clone)]
struct ReferenceEvidence {
    source_index: usize,
    source_session_label: String,
    event_timestamp: String,
    available_timestamp: String,
    event_ns: i64,
    available_ns: i64,
}

#[derive(Clone)]
struct DestinationSessionIndex {
    rows_by_session: HashMap<String, Vec<usize>>,
    indexed_row_count: usize,
}

trait ProjectionOperationObserver {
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
    session_labels: &[String],
    observer: &mut O,
) -> DestinationSessionIndex {
    observer.destination_index_built();
    let mut rows_by_session: HashMap<String, Vec<usize>> = HashMap::new();
    for (row, session_label) in session_labels.iter().enumerate() {
        observer.destination_row_indexed();
        rows_by_session
            .entry(session_label.clone())
            .or_default()
            .push(row);
    }
    DestinationSessionIndex {
        rows_by_session,
        indexed_row_count: session_labels.len(),
    }
}

fn reference_is_preferred(
    candidate_id: &str,
    candidate: &ReferenceEvidence,
    current_id: &str,
    current: &ReferenceEvidence,
) -> bool {
    candidate.available_ns > current.available_ns
        || (candidate.available_ns == current.available_ns
            && (candidate.event_ns > current.event_ns
                || (candidate.event_ns == current.event_ns && candidate_id < current_id)))
}

fn select_reference_evidence_with_observer<'a, O: ProjectionOperationObserver>(
    keys: &'a [(String, String)],
    raw_rows: &'a HashMap<(String, String), ReferenceEvidence>,
    cutoff_ns: Option<i64>,
    observer: &mut O,
) -> Result<(&'a (String, String), &'a ReferenceEvidence, bool), String> {
    let mut newest: Option<(&(String, String), &ReferenceEvidence)> = None;
    let mut newest_eligible: Option<(&(String, String), &ReferenceEvidence)> = None;
    for key in keys {
        observer.raw_candidate_considered();
        let row = raw_rows
            .get(key)
            .ok_or_else(|| "v3 runtime reference session index is inconsistent".to_string())?;
        if newest.is_none_or(|(current_key, current)| {
            reference_is_preferred(&key.1, row, &current_key.1, current)
        }) {
            newest = Some((key, row));
        }
        if cutoff_ns.is_some_and(|cutoff| row.available_ns <= cutoff)
            && newest_eligible.is_none_or(|(current_key, current)| {
                reference_is_preferred(&key.1, row, &current_key.1, current)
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
fn select_reference_evidence<'a>(
    keys: &'a [(String, String)],
    raw_rows: &'a HashMap<(String, String), ReferenceEvidence>,
    cutoff_ns: Option<i64>,
) -> Result<(&'a (String, String), &'a ReferenceEvidence, bool), String> {
    let mut observer = NoopProjectionOperationObserver;
    select_reference_evidence_with_observer(keys, raw_rows, cutoff_ns, &mut observer)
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
    execution_times: Vec<String>,
    first_execution_session: Option<String>,
    destination_row_indices: DestinationSessionIndex,
    sessions: HashMap<String, MarketDataSessionWindowV2>,
    mappings_by_feature: HashMap<String, Vec<EligibilityMappingEvidence>>,
}

fn build_reference_projection_context_with_observer<O: ProjectionOperationObserver>(
    eligibility_mapping: &DataFrame,
    execution_timeline: &DataFrame,
    session_windows: &[MarketDataSessionWindowV2],
    observer: &mut O,
) -> Result<ReferenceProjectionContext, String> {
    let execution_times = string_values(execution_timeline, "Time")?;
    let execution_sessions = string_values(execution_timeline, "session_label")?;
    if execution_times.len() != execution_sessions.len() {
        return Err("v3 runtime execution timeline columns have inconsistent lengths".to_string());
    }
    let destination_row_indices =
        index_destination_sessions_with_observer(&execution_sessions, observer);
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
        execution_times,
        first_execution_session: execution_sessions.iter().min().cloned(),
        destination_row_indices,
        sessions,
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

fn compute_reference_source_fields(
    reference: &crate::market_data_kernel::ReferenceStream,
    source_values: &[f64],
    source_session_labels: &[String],
    specs: &[ComputedFieldSpec],
) -> Result<BTreeMap<String, Vec<f64>>, String> {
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
        source_values.to_vec(),
    )]);
    let mut computed = compute_fields(
        source_values,
        &market_fields,
        source_session_labels,
        source_values.len(),
        1,
        specs,
    )
    .map_err(|error| format!("v3 runtime source-domain computation failed: {error}"))?;
    let mut source_fields =
        BTreeMap::from([(reference.feature_id.clone(), source_values.to_vec())]);
    for spec in specs {
        let name = spec.name.trim().to_lowercase();
        let values = computed.remove(&name).ok_or_else(|| {
            format!("v3 runtime source-domain field was not materialized: {name}")
        })?;
        source_fields.insert(name, values);
    }
    Ok(source_fields)
}

fn build_reference_frames_from_context_with_observer<O: ProjectionOperationObserver>(
    source: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    specs: &[ComputedFieldSpec],
    observer: &mut O,
) -> Result<BTreeMap<String, DataFrame>, String> {
    let feature_ids = string_values(source, "feature_id")?;
    let source_row_ids = string_values(source, "source_row_id")?;
    let source_session_labels = string_values(source, "source_session_label")?;
    let events = timestamp_strings(source, "event_timestamp")?;
    let available = timestamp_strings(source, "available_timestamp")?;
    let source_values = float_values(source, "value")?;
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
    let source_fields =
        compute_reference_source_fields(reference, &source_values, &source_session_labels, specs)?;
    let max_age_ns = parse_external_feature_max_age_ns(reference.availability_identity.max_age())
        .map_err(str::to_string)?;

    let mut raw_rows = HashMap::new();
    let mut raw_rows_by_session: HashMap<String, Vec<(String, String)>> = HashMap::new();
    for index in 0..source.height() {
        observer.raw_row_read();
        if feature_ids[index] != reference.feature_id {
            return Err("v3 runtime reference feature binding is invalid".to_string());
        }
        let key = (feature_ids[index].clone(), source_row_ids[index].clone());
        if raw_rows
            .insert(
                key.clone(),
                ReferenceEvidence {
                    source_index: index,
                    source_session_label: source_session_labels[index].clone(),
                    event_timestamp: events[index].clone(),
                    available_timestamp: available[index].clone(),
                    event_ns: parse_utc_nanos(&events[index]).map_err(|error| error.to_string())?,
                    available_ns: parse_utc_nanos(&available[index])
                        .map_err(|error| error.to_string())?,
                },
            )
            .is_some()
        {
            return Err("v3 runtime reference contains duplicate source_row_id".to_string());
        }
        raw_rows_by_session
            .entry(source_session_labels[index].clone())
            .or_default()
            .push(key);
    }

    let mappings = context
        .mappings_by_feature
        .get(&reference.feature_id)
        .ok_or_else(|| "v3 runtime eligibility mapping feature is missing".to_string())?;
    let mut projected_values = source_fields
        .keys()
        .map(|name| (name.clone(), vec![None; context.execution_times.len()]))
        .collect::<BTreeMap<_, _>>();
    let mut projected_eligible = vec![false; context.execution_times.len()];
    let mut projected_source_ids = vec![None; context.execution_times.len()];
    let mut projected_events = vec![None; context.execution_times.len()];
    let mut projected_available = vec![None; context.execution_times.len()];
    let mut mapped_sessions = HashSet::new();
    for mapping in mappings {
        observer.mapping_row_consumed();
        let source_session = &mapping.source_session_label;
        if !mapped_sessions.insert(source_session.clone()) {
            return Err("v3 runtime eligibility mapping is ambiguous".to_string());
        }
        let mapping_key = (reference.feature_id.clone(), mapping.source_row_id.clone());
        let mapped_raw = raw_rows
            .get(&mapping_key)
            .ok_or_else(|| "v3 runtime eligibility source row is missing".to_string())?;
        if mapped_raw.source_session_label != *source_session {
            return Err("v3 runtime eligibility source session is invalid".to_string());
        }
        let raw_session_rows = raw_rows_by_session
            .get(source_session)
            .ok_or_else(|| "v3 runtime eligibility source session is missing".to_string())?;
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
        let (selected_key, raw, available_by_cutoff) = select_reference_evidence_with_observer(
            raw_session_rows,
            &raw_rows,
            destination_cutoff_ns,
            observer,
        )?;
        if selected_key != &mapping_key {
            return Err(
                "v3 runtime eligibility mapping does not select the deterministic raw row"
                    .to_string(),
            );
        }
        if raw.event_timestamp != mapping.selected_event_timestamp
            || raw.available_timestamp != mapping.selected_available_timestamp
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
                    Some(rows) => rows,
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
                    for (name, values) in &source_fields {
                        projected_values.get_mut(name).ok_or_else(|| {
                            "v3 runtime source-domain projection index is inconsistent".to_string()
                        })?[*row] = Some(values[raw.source_index]);
                    }
                    projected_eligible[*row] = true;
                    projected_source_ids[*row] = Some(mapping.source_row_id.clone());
                    projected_events[*row] = Some(raw.event_timestamp.clone());
                    projected_available[*row] = Some(raw.available_timestamp.clone());
                }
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
    if mapped_sessions.len() != raw_rows_by_session.len()
        || raw_rows_by_session
            .keys()
            .any(|session| !mapped_sessions.contains(session))
    {
        return Err("v3 runtime eligibility mapping has missing reference sessions".to_string());
    }

    projected_values
        .into_iter()
        .map(|(name, values)| {
            let frame = DataFrame::new(
                context.execution_times.len(),
                vec![
                    Series::new("Time".into(), context.execution_times.clone()).into(),
                    Series::new(name.clone().into(), values).into(),
                    Series::new(
                        format!("{name}__eligible").into(),
                        projected_eligible.clone(),
                    )
                    .into(),
                    Series::new("source_row_id".into(), projected_source_ids.clone()).into(),
                    Series::new("event_timestamp".into(), projected_events.clone()).into(),
                    Series::new("available_timestamp".into(), projected_available.clone()).into(),
                ],
            )
            .map_err(|error| error.to_string())?;
            Ok((name, frame))
        })
        .collect()
}

#[cfg(test)]
fn build_reference_frame_from_context_with_observer<O: ProjectionOperationObserver>(
    source: &DataFrame,
    reference: &crate::market_data_kernel::ReferenceStream,
    context: &ReferenceProjectionContext,
    observer: &mut O,
) -> Result<DataFrame, String> {
    build_reference_frames_from_context_with_observer(source, reference, context, &[], observer)?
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
        BarTimestampSemanticsV1, ContractBarAlignmentV1,
    };
    use crate::market_data_kernel::{
        AvailabilityIdentity, BarSpec, ExecutionStream as SealedExecutionStream,
        ExecutionTimestampSemantics, ReferenceSource, ReferenceStream,
    };
    use arrow_array::{
        ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
        TimestampNanosecondArray,
    };
    use arrow_schema::{DataType as ArrowDataType, Field, Schema};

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
    fn timestamp_columns_are_rendered_as_canonical_utc_rfc3339() {
        let nanos = parse_utc_nanos("2024-03-08T14:30:00.123456789Z").unwrap();
        let frame = DataFrame::new(1, vec![timestamp_column("event_timestamp", &[nanos])]).unwrap();

        assert_eq!(
            timestamp_strings(&frame, "event_timestamp").unwrap(),
            vec!["2024-03-08T14:30:00.123456789Z"]
        );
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
        let evidence = |event_ns, available_ns| ReferenceEvidence {
            source_index: 0,
            source_session_label: "2024-03-08".to_string(),
            event_timestamp: format!("event-{event_ns}"),
            available_timestamp: format!("available-{available_ns}"),
            event_ns,
            available_ns,
        };
        let feature = "reference_market_direction".to_string();
        let key_b = (feature.clone(), "row-b".to_string());
        let key_a = (feature.clone(), "row-a".to_string());
        let key_event = (feature.clone(), "row-event".to_string());
        let key_available = (feature, "row-available".to_string());
        let raw_rows = HashMap::from([
            (key_b.clone(), evidence(10, 20)),
            (key_a.clone(), evidence(10, 20)),
            (key_event.clone(), evidence(11, 20)),
            (key_available.clone(), evidence(1, 21)),
        ]);

        let row_id_tie = vec![key_b.clone(), key_a.clone()];
        let (selected, _, _) =
            select_reference_evidence(&row_id_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, &key_a);
        let event_tie = vec![key_b.clone(), key_a, key_event.clone()];
        let (selected, _, _) = select_reference_evidence(&event_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, &key_event);
        let availability_tie = vec![key_b, key_event, key_available.clone()];
        let (selected, _, _) =
            select_reference_evidence(&availability_tie, &raw_rows, Some(100)).unwrap();
        assert_eq!(selected, &key_available);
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
        assert_eq!(
            operations.raw_candidates_considered,
            trading_sessions * 2 * 2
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
}
