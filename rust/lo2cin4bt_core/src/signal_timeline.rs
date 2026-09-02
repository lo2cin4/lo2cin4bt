use crate::artifact_tables::{shared_locator_manifest, SharedResultTableWriter};
use crate::candidate_identity::parse_candidate_id;
use crate::computed_fields::returns::{
    session_return_series, simple_return, ReturnSeriesError, SessionReturnSeries,
};
use crate::metrics::{run_metrics_batch, EquityMetricRow, MetricsBatchInput, MetricsError};
use crate::result_validator::ResultValidationReport;
use crate::timeline::{
    run_timeline_accounting, TimelineAccountingConfig, TimelineAccountingError,
    TimelineAccountingSummary, TimelineActionInput, TimelineCheckpointEvent,
    TimelineCheckpointInput,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum SignalTimelineError {
    #[error("signal timeline input arrays must have equal non-zero length")]
    InvalidLength,
    #[error("asset symbol is required")]
    MissingAsset,
    #[error("target weight must be finite and non-negative")]
    InvalidTargetWeight,
    #[error("dynamic target weight must be finite or NaN at row {row}")]
    InvalidDynamicTargetWeight { row: usize },
    #[error("non-finite price in {field} at row {row}")]
    NonFinitePrice { field: &'static str, row: usize },
    #[error(transparent)]
    ReturnSeries(#[from] ReturnSeriesError),
    #[error(transparent)]
    Accounting(#[from] TimelineAccountingError),
    #[error("artifact export failed: {0}")]
    ArtifactExport(String),
    #[error("invalid canonical candidate_id: {0}")]
    InvalidCandidateId(String),
    #[error("duplicate canonical candidate_id: {0}")]
    DuplicateCandidateId(String),
    #[error(transparent)]
    Metrics(#[from] MetricsError),
    #[error("batch execution canceled")]
    Canceled,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetNextOpenSignalInput {
    pub config: TimelineAccountingConfig,
    pub asset: String,
    pub dates: Vec<String>,
    pub open: Vec<f64>,
    pub close: Vec<f64>,
    pub entry_signal: Vec<bool>,
    pub exit_signal: Vec<bool>,
    #[serde(default = "default_target_weight")]
    pub target_weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetSignalCandidateInput {
    pub candidate_id: String,
    #[serde(default)]
    pub resolved_params: BTreeMap<String, String>,
    pub entry_signal: Vec<bool>,
    pub exit_signal: Vec<bool>,
    #[serde(default = "default_target_weight")]
    pub target_weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetSignalBatchInput {
    pub config: TimelineAccountingConfig,
    pub asset: String,
    pub dates: Vec<String>,
    pub open: Vec<f64>,
    pub close: Vec<f64>,
    #[serde(default)]
    pub include_full_results: bool,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    pub candidates: Vec<SingleAssetSignalCandidateInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetPositionDecisionCandidateInput {
    pub candidate_id: String,
    #[serde(default)]
    pub resolved_params: BTreeMap<String, String>,
    pub entry_signal: Vec<bool>,
    pub position_weight_series: Vec<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetPositionDecisionBatchInput {
    pub config: TimelineAccountingConfig,
    pub asset: String,
    pub dates: Vec<String>,
    pub open: Vec<f64>,
    pub close: Vec<f64>,
    #[serde(default)]
    pub include_full_results: bool,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    pub candidates: Vec<SingleAssetPositionDecisionCandidateInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetSignalCompactResult {
    pub candidate_id: String,
    pub resolved_params: BTreeMap<String, String>,
    pub final_equity: f64,
    pub total_return: f64,
    pub cagr: f64,
    pub sharpe: f64,
    pub max_drawdown: f64,
    pub intraday_max_drawdown: Option<f64>,
    pub days: usize,
    pub active_rebalances: usize,
    pub average_turnover: f64,
    pub average_gross_exposure: f64,
    pub exposure_ratio: f64,
    pub nonzero_return_days: usize,
    pub result_validation: ResultValidationReport,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeline: Option<TimelineAccountingSummary>,
}

type CandidateObserver<'a> = dyn FnMut(
        usize,
        &str,
        &mut TimelineAccountingSummary,
        &mut SingleAssetSignalCompactResult,
    ) -> Result<Option<Value>, SignalTimelineError>
    + 'a;

#[derive(Debug, Clone)]
pub(crate) struct TrustedSignalTimeline {
    pub(crate) events: Vec<TimelineCheckpointEvent>,
    pub(crate) rebalance_audit: Vec<BTreeMap<String, Value>>,
    pub(crate) rebalance_trades: Vec<BTreeMap<String, Value>>,
}

fn trusted_timeline_from_summary(summary: &mut TimelineAccountingSummary) -> TrustedSignalTimeline {
    TrustedSignalTimeline {
        events: std::mem::take(&mut summary.events)
            .into_iter()
            .filter(|event| !event.actions.is_empty())
            .collect(),
        rebalance_audit: std::mem::take(&mut summary.result_tables.rebalance_audit),
        rebalance_trades: std::mem::take(&mut summary.result_tables.rebalance_trades),
    }
}

pub(crate) fn trusted_timeline_for_audit(
    summary: &TimelineAccountingSummary,
) -> TrustedSignalTimeline {
    TrustedSignalTimeline {
        events: summary
            .events
            .iter()
            .filter(|event| !event.actions.is_empty())
            .cloned()
            .collect(),
        rebalance_audit: summary.result_tables.rebalance_audit.clone(),
        rebalance_trades: summary.result_tables.rebalance_trades.clone(),
    }
}

fn register_candidate_id(
    candidate_id: String,
    seen_ids: &mut HashSet<String>,
) -> Result<String, SignalTimelineError> {
    parse_candidate_id(&candidate_id).map_err(SignalTimelineError::InvalidCandidateId)?;
    if !seen_ids.insert(candidate_id.clone()) {
        return Err(SignalTimelineError::DuplicateCandidateId(candidate_id));
    }
    Ok(candidate_id)
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleAssetSignalBatchSummary {
    pub candidate_count: usize,
    pub results: Vec<SingleAssetSignalCompactResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub artifact_bundle: Option<RustArtifactBundle>,
    #[serde(skip)]
    pub(crate) trusted_timelines: Vec<TrustedSignalTimeline>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RustArtifactBundle {
    pub schema_version: String,
    pub artifact_type: String,
    pub run_id: String,
    pub candidate_count: usize,
    pub bundle_paths: BTreeMap<String, String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bundle_parts: Option<BTreeMap<String, Vec<String>>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub locator_path: Option<String>,
}

#[derive(Debug)]
pub(crate) struct StreamingArtifactWriter {
    output_dir: PathBuf,
    stage_root: PathBuf,
    final_root: PathBuf,
    run_id: String,
    expected_candidates: usize,
    candidate_ids: BTreeMap<String, usize>,
    candidate_tables: BTreeMap<String, BTreeMap<String, usize>>,
    table_writers: Option<BTreeMap<String, SharedResultTableWriter>>,
    published: bool,
}

impl StreamingArtifactWriter {
    fn new(
        output_dir: &str,
        run_id: &str,
        expected_candidates: usize,
    ) -> Result<Self, SignalTimelineError> {
        let output_dir = PathBuf::from(output_dir);
        fs::create_dir_all(&output_dir)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        let safe_run_id = slugify(run_id);
        let stage_root =
            output_dir.join(format!(".{safe_run_id}.parts.tmp.{}", std::process::id()));
        let final_root = output_dir.join(format!("{safe_run_id}_shared_parts"));
        if stage_root.exists() || final_root.exists() {
            return Err(SignalTimelineError::ArtifactExport(
                "streaming artifact run path already exists".to_string(),
            ));
        }
        fs::create_dir_all(&stage_root)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        Ok(Self {
            output_dir,
            stage_root,
            final_root,
            run_id: safe_run_id,
            expected_candidates,
            candidate_ids: BTreeMap::new(),
            candidate_tables: BTreeMap::new(),
            table_writers: Some(BTreeMap::new()),
            published: false,
        })
    }

    #[cfg(test)]
    fn retained_detailed_candidate_count(&self) -> usize {
        0
    }

    fn append_candidate(
        &mut self,
        candidate_index: usize,
        candidate_id: &str,
        summary: &TimelineAccountingSummary,
        audit: Option<&Value>,
    ) -> Result<Option<RustArtifactBundle>, SignalTimelineError> {
        if self
            .candidate_ids
            .insert(candidate_id.to_string(), candidate_index)
            .is_some()
        {
            return Err(SignalTimelineError::DuplicateCandidateId(
                candidate_id.to_string(),
            ));
        }
        let mut tables = BTreeMap::new();
        for table_key in [
            "equity_curve",
            "execution_equity_curve",
            "holdings",
            "rebalance_audit",
            "rebalance_trades",
            "risk_gate_events",
            "settlements",
            "asset_trade_ledger",
            "asset_fill_ledger",
            "asset_ledger_summary",
            "asset_pnl_ledger",
        ] {
            let rows = candidate_table_rows(candidate_id, summary, table_key);
            let writers = self.table_writers.as_mut().ok_or_else(|| {
                SignalTimelineError::ArtifactExport(
                    "shared result table writers are already closed".to_string(),
                )
            })?;
            if !writers.contains_key(table_key) {
                let path = self.stage_root.join(format!("{table_key}.parquet"));
                let writer = SharedResultTableWriter::create(&path, table_key, &rows)
                    .map_err(SignalTimelineError::ArtifactExport)?;
                writers.insert(table_key.to_string(), writer);
            }
            writers
                .get_mut(table_key)
                .expect("shared result table writer exists")
                .append(&rows)
                .map_err(SignalTimelineError::ArtifactExport)?;
            tables.insert(table_key.to_string(), rows.len());
        }
        if let Some(audit) = audit {
            let rows = combined_audit_rows(&[(candidate_id.to_string(), audit.clone())]);
            let writers = self.table_writers.as_mut().ok_or_else(|| {
                SignalTimelineError::ArtifactExport(
                    "shared result table writers are already closed".to_string(),
                )
            })?;
            if !writers.contains_key("bar_time_audit") {
                let path = self.stage_root.join("bar_time_audit.parquet");
                let writer = SharedResultTableWriter::create(&path, "bar_time_audit", &rows)
                    .map_err(SignalTimelineError::ArtifactExport)?;
                writers.insert("bar_time_audit".to_string(), writer);
            }
            writers
                .get_mut("bar_time_audit")
                .expect("bar-time audit writer exists")
                .append(&rows)
                .map_err(SignalTimelineError::ArtifactExport)?;
            tables.insert("bar_time_audit".to_string(), rows.len());
        }
        self.candidate_tables
            .insert(candidate_id.to_string(), tables);
        Ok(None)
    }

    fn finish(mut self) -> Result<RustArtifactBundle, SignalTimelineError> {
        if self.candidate_ids.len() != self.expected_candidates {
            return Err(SignalTimelineError::ArtifactExport(
                "streaming artifact candidate count is incomplete".to_string(),
            ));
        }
        let writers = self.table_writers.take().ok_or_else(|| {
            SignalTimelineError::ArtifactExport(
                "shared result table writers are already closed".to_string(),
            )
        })?;
        let table_keys = writers.keys().cloned().collect::<Vec<_>>();
        for writer in writers.into_values() {
            writer
                .finish()
                .map_err(SignalTimelineError::ArtifactExport)?;
        }
        let mut bundle_parts: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for table_key in &table_keys {
            bundle_parts.insert(
                table_key.clone(),
                vec![self
                    .final_root
                    .join(format!("{table_key}.parquet"))
                    .to_string_lossy()
                    .to_string()],
            );
        }
        let bundle_paths = bundle_parts
            .iter()
            .filter_map(|(key, paths)| paths.first().map(|path| (key.clone(), path.clone())))
            .collect::<BTreeMap<_, _>>();
        let candidates = self
            .candidate_ids
            .iter()
            .enumerate()
            .map(|(candidate_index, (candidate_id, _original_index))| {
                let mut tables = BTreeMap::new();
                if let Some(candidate_tables) = self.candidate_tables.get(candidate_id) {
                    for (table_key, row_count) in candidate_tables {
                        let path = self
                            .final_root
                            .join(format!("{table_key}.parquet"))
                            .to_string_lossy()
                            .to_string();
                        tables.insert(
                            table_key.clone(),
                            serde_json::json!({"path": path, "row_count": row_count}),
                        );
                    }
                }
                serde_json::json!({
                    "candidate_index": candidate_index,
                    "candidate_id": candidate_id,
                    "tables": tables,
                })
            })
            .collect::<Vec<_>>();
        let manifest = shared_locator_manifest(&self.run_id, &bundle_parts, candidates);
        let locator_stage_path = self
            .stage_root
            .join(format!("{}_candidate_detail_locator.json", self.run_id));
        let bytes = serde_json::to_vec_pretty(&manifest)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        fs::write(&locator_stage_path, bytes)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        for paths in bundle_parts.values() {
            for path in paths {
                let final_path = PathBuf::from(path);
                let relative = final_path.strip_prefix(&self.final_root).map_err(|_| {
                    SignalTimelineError::ArtifactExport(
                        "streaming artifact path escaped final root".to_string(),
                    )
                })?;
                if !self.stage_root.join(relative).is_file() {
                    return Err(SignalTimelineError::ArtifactExport(
                        "streaming artifact part is missing before publish".to_string(),
                    ));
                }
            }
        }
        fs::rename(&self.stage_root, &self.final_root)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        self.published = true;
        let locator_path = self
            .final_root
            .join(format!("{}_candidate_detail_locator.json", self.run_id));
        Ok(RustArtifactBundle {
            schema_version: "rust_portfolio_result_bundle.v1".to_string(),
            artifact_type: "rust_single_asset_signal_matrix_bundle".to_string(),
            run_id: self.run_id.clone(),
            candidate_count: self.expected_candidates,
            bundle_paths,
            bundle_parts: Some(bundle_parts),
            locator_path: Some(locator_path.to_string_lossy().to_string()),
        })
    }
}

impl Drop for StreamingArtifactWriter {
    fn drop(&mut self) {
        if !self.published {
            drop(self.table_writers.take());
            let _ = fs::remove_dir_all(&self.stage_root);
        }
        let _ = &self.output_dir;
    }
}

fn candidate_table_rows(
    candidate_id: &str,
    summary: &TimelineAccountingSummary,
    table_key: &str,
) -> Vec<BTreeMap<String, Value>> {
    let rows = match table_key {
        "equity_curve" => &summary.result_tables.equity_curve,
        "execution_equity_curve" => &summary.result_tables.execution_equity_curve,
        "holdings" => &summary.result_tables.holdings,
        "rebalance_audit" => &summary.result_tables.rebalance_audit,
        "rebalance_trades" => &summary.result_tables.rebalance_trades,
        "risk_gate_events" => &summary.result_tables.risk_gate_events,
        "settlements" => &summary.result_tables.settlements,
        "asset_trade_ledger" => &summary.result_tables.asset_trade_ledger,
        "asset_fill_ledger" => &summary.result_tables.asset_fill_ledger,
        "asset_ledger_summary" => &summary.result_tables.asset_ledger_summary,
        "asset_pnl_ledger" => &summary.result_tables.asset_pnl_ledger,
        _ => return Vec::new(),
    };
    rows.iter()
        .map(|row| {
            let mut enriched = row.clone();
            enriched.insert(
                "Backtest_id".to_string(),
                Value::String(candidate_id.to_string()),
            );
            enriched
        })
        .collect()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CalendarSameSessionCandidateInput {
    pub candidate_id: String,
    #[serde(default)]
    pub resolved_params: BTreeMap<String, String>,
    pub ordinal: i32,
    pub weekday: String,
    #[serde(default)]
    pub months: Vec<u32>,
    #[serde(default = "default_target_weight")]
    pub target_weight: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CalendarSameSessionBatchInput {
    pub config: TimelineAccountingConfig,
    pub asset: String,
    pub dates: Vec<String>,
    pub open: Vec<f64>,
    pub close: Vec<f64>,
    #[serde(default)]
    pub include_full_results: bool,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    pub candidates: Vec<CalendarSameSessionCandidateInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CalendarOverlayBatchInput {
    pub config: TimelineAccountingConfig,
    pub assets: Vec<String>,
    pub dates: Vec<String>,
    pub open: BTreeMap<String, Vec<f64>>,
    pub close: BTreeMap<String, Vec<f64>>,
    pub baseline_weights: BTreeMap<String, f64>,
    pub event_weights: BTreeMap<String, f64>,
    #[serde(default)]
    pub include_full_results: bool,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    pub candidates: Vec<CalendarSameSessionCandidateInput>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetTimerCandidateInput {
    pub candidate_id: String,
    #[serde(default)]
    pub resolved_params: BTreeMap<String, String>,
    pub entry_signal: Vec<bool>,
    pub hold_bars: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResetTimerBatchInput {
    pub config: TimelineAccountingConfig,
    pub assets: Vec<String>,
    pub dates: Vec<String>,
    pub open: BTreeMap<String, Vec<f64>>,
    pub close: BTreeMap<String, Vec<f64>>,
    pub baseline_weights: BTreeMap<String, f64>,
    pub event_weights: BTreeMap<String, f64>,
    pub restore_weights: BTreeMap<String, f64>,
    #[serde(default)]
    pub entry_offset_bars: usize,
    #[serde(default)]
    pub entry_phase: String,
    #[serde(default)]
    pub restore_phase: String,
    #[serde(default)]
    pub include_full_results: bool,
    #[serde(default)]
    pub artifact_output_dir: Option<String>,
    #[serde(default)]
    pub artifact_run_id: Option<String>,
    pub candidates: Vec<ResetTimerCandidateInput>,
}

fn default_target_weight() -> f64 {
    1.0
}

pub fn run_single_asset_next_open_signal_timeline(
    input: SingleAssetNextOpenSignalInput,
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    validate_signal_input(&input)?;
    let returns = session_return_series(&input.open, &input.close)?;
    run_single_asset_next_open_signal_timeline_with_returns(input, &returns)
}

fn run_single_asset_next_open_signal_timeline_with_returns(
    input: SingleAssetNextOpenSignalInput,
    returns: &SessionReturnSeries,
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    let asset = input.asset.trim().to_string();
    let mut checkpoints = Vec::with_capacity(input.dates.len() * 2);

    for row_idx in 0..input.dates.len() {
        let mut open_actions = Vec::new();
        if row_idx > 0 {
            if input.entry_signal[row_idx - 1] {
                open_actions.push(TimelineActionInput {
                    action: "enter".to_string(),
                    target_weights: weights(&asset, input.target_weight),
                    reason: Some("entry +1 open".to_string()),
                });
            }
            if input.exit_signal[row_idx - 1] {
                open_actions.push(TimelineActionInput {
                    action: "exit".to_string(),
                    target_weights: BTreeMap::new(),
                    reason: Some("exit +1 open".to_string()),
                });
            }
        }

        checkpoints.push(TimelineCheckpointInput {
            date: input.dates[row_idx].clone(),
            phase: "open".to_string(),
            returns: asset_return(&asset, returns.overnight[row_idx]),
            actions: open_actions,
        });
        checkpoints.push(TimelineCheckpointInput {
            date: input.dates[row_idx].clone(),
            phase: "close".to_string(),
            returns: asset_return(&asset, returns.intraday[row_idx]),
            actions: Vec::new(),
        });
    }

    Ok(run_timeline_accounting(
        crate::timeline::TimelineAccountingInput {
            config: input.config,
            checkpoints,
        },
    )?)
}

pub fn run_single_asset_next_open_signal_batch(
    input: SingleAssetSignalBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    run_single_asset_next_open_signal_batch_with_control(input, usize::MAX, &|| false, &|_| {})
}

pub(crate) fn run_single_asset_next_open_signal_batch_with_control(
    input: SingleAssetSignalBatchInput,
    chunk_size: usize,
    canceled: &dyn Fn() -> bool,
    on_candidate_completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    run_single_asset_next_open_signal_batch_with_control_and_observer(
        input,
        chunk_size,
        canceled,
        on_candidate_completed,
        None,
    )
}

pub(crate) fn run_single_asset_next_open_signal_batch_with_control_and_observer(
    input: SingleAssetSignalBatchInput,
    chunk_size: usize,
    canceled: &dyn Fn() -> bool,
    on_candidate_completed: &dyn Fn(usize),
    candidate_observer: Option<&mut CandidateObserver<'_>>,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    run_single_asset_next_open_signal_batch_with_control_and_observer_and_audit_sink(
        input,
        chunk_size,
        canceled,
        on_candidate_completed,
        candidate_observer,
        None,
    )
}

pub(crate) fn run_single_asset_next_open_signal_batch_with_control_and_observer_and_audit_sink(
    input: SingleAssetSignalBatchInput,
    chunk_size: usize,
    canceled: &dyn Fn() -> bool,
    on_candidate_completed: &dyn Fn(usize),
    mut candidate_observer: Option<&mut CandidateObserver<'_>>,
    artifact_writer: Option<Rc<RefCell<StreamingArtifactWriter>>>,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    let row_count = input.dates.len();
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    let mut seen_ids = HashSet::new();
    let mut results = vec![None; input.candidates.len()];
    let mut trusted_timelines = vec![None; input.candidates.len()];
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false);
    let mut artifact_writer = if export_artifacts {
        Some(Rc::new(RefCell::new(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input.artifact_run_id.as_deref().unwrap_or("signal_matrix"),
            input.candidates.len(),
        )?)))
    } else {
        artifact_writer
    };
    let effective_chunk_size = chunk_size.max(1);
    let candidate_total = input.candidates.len();
    let returns = session_return_series(&input.open, &input.close)?;
    let mut candidates = input.candidates.into_iter().enumerate().collect::<Vec<_>>();
    candidates.sort_by(|left, right| left.1.candidate_id.cmp(&right.1.candidate_id));

    for (processed_index, (candidate_index, candidate)) in candidates.into_iter().enumerate() {
        if canceled() {
            return Err(SignalTimelineError::Canceled);
        }
        if candidate.entry_signal.len() != row_count || candidate.exit_signal.len() != row_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        let timeline_input = SingleAssetNextOpenSignalInput {
            config: input.config.clone(),
            asset: input.asset.clone(),
            dates: input.dates.clone(),
            open: input.open.clone(),
            close: input.close.clone(),
            entry_signal: candidate.entry_signal,
            exit_signal: candidate.exit_signal,
            target_weight: candidate.target_weight,
        };
        validate_signal_input(&timeline_input)?;
        let mut summary =
            run_single_asset_next_open_signal_timeline_with_returns(timeline_input, &returns)?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result_timeline = if input.include_full_results && !export_artifacts {
            Some(summary.clone())
        } else {
            None
        };
        let mut result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: result_timeline,
        };
        let audit = if let Some(observer) = candidate_observer.as_deref_mut() {
            let candidate_id_for_observer = result.candidate_id.clone();
            observer(
                candidate_index,
                &candidate_id_for_observer,
                &mut summary,
                &mut result,
            )?
        } else {
            trusted_timelines[candidate_index] = Some(if artifact_writer.is_some() {
                trusted_timeline_for_audit(&summary)
            } else {
                trusted_timeline_from_summary(&mut summary)
            });
            None
        };
        if let Some(writer) = artifact_writer.as_ref() {
            writer.borrow_mut().append_candidate(
                candidate_index,
                &result.candidate_id,
                &summary,
                audit.as_ref(),
            )?;
        }
        results[candidate_index] = Some(result);
        let completed = processed_index + 1;
        if completed % effective_chunk_size == 0 || completed == candidate_total {
            on_candidate_completed(completed);
        }
    }
    if canceled() {
        return Err(SignalTimelineError::Canceled);
    }
    let artifact_bundle = if export_artifacts {
        let writer = artifact_writer.take().ok_or_else(|| {
            SignalTimelineError::ArtifactExport("managed artifact writer is missing".to_string())
        })?;
        Some(
            Rc::try_unwrap(writer)
                .map_err(|_| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is still borrowed".to_string(),
                    )
                })?
                .into_inner()
                .finish()?,
        )
    } else {
        None
    };
    let results = results
        .into_iter()
        .map(|result| {
            result.ok_or_else(|| {
                SignalTimelineError::ArtifactExport(
                    "candidate result ordering is incomplete".to_string(),
                )
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let trusted_timelines = trusted_timelines.into_iter().flatten().collect();

    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines,
    })
}

pub fn run_single_asset_position_decision_batch(
    input: SingleAssetPositionDecisionBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    let row_count = input.dates.len();
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    let asset = input.asset.trim().to_string();
    let returns = session_return_series(&input.open, &input.close)?;
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(input.candidates.len());
    let mut trusted_timelines = Vec::with_capacity(input.candidates.len());
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .is_some_and(|value| !value.trim().is_empty());
    let mut artifact_writer = if export_artifacts {
        Some(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input
                .artifact_run_id
                .as_deref()
                .unwrap_or("position_decision_batch"),
            input.candidates.len(),
        )?)
    } else {
        None
    };

    for candidate in input.candidates {
        if candidate.entry_signal.len() != row_count
            || candidate.position_weight_series.len() != row_count
        {
            return Err(SignalTimelineError::InvalidLength);
        }
        for (row, target) in candidate.position_weight_series.iter().enumerate() {
            if target.is_infinite() {
                return Err(SignalTimelineError::InvalidDynamicTargetWeight { row });
            }
        }
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;
        let mut checkpoints = Vec::with_capacity(row_count * 2);
        for row in 0..row_count {
            let target = candidate.position_weight_series[row];
            let apply = candidate.entry_signal[row] && target.is_finite();
            checkpoints.push(TimelineCheckpointInput {
                date: input.dates[row].clone(),
                phase: "open".to_string(),
                returns: asset_return(&asset, returns.overnight[row]),
                actions: apply
                    .then(|| TimelineActionInput {
                        action: "apply_position_decision".to_string(),
                        target_weights: weights(&asset, target),
                        reason: Some("sealed pre-session dynamic target".to_string()),
                    })
                    .into_iter()
                    .collect(),
            });
            checkpoints.push(TimelineCheckpointInput {
                date: input.dates[row].clone(),
                phase: "close".to_string(),
                returns: asset_return(&asset, returns.intraday[row]),
                actions: apply
                    .then(|| TimelineActionInput {
                        action: "flatten".to_string(),
                        target_weights: BTreeMap::new(),
                        reason: Some("same-session close".to_string()),
                    })
                    .into_iter()
                    .collect(),
            });
        }
        let mut summary = run_timeline_accounting(crate::timeline::TimelineAccountingInput {
            config: input.config.clone(),
            checkpoints,
        })?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result_timeline = if input.include_full_results && !export_artifacts {
            Some(summary.clone())
        } else {
            None
        };
        let result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: result_timeline,
        };
        if let Some(writer) = artifact_writer.as_mut() {
            writer.append_candidate(results.len(), &result.candidate_id, &summary, None)?;
        } else {
            trusted_timelines.push(trusted_timeline_from_summary(&mut summary));
        }
        results.push(result);
    }
    let artifact_bundle = if export_artifacts {
        Some(
            artifact_writer
                .take()
                .ok_or_else(|| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is missing".to_string(),
                    )
                })?
                .finish()?,
        )
    } else {
        None
    };
    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines,
    })
}

/// Apply signed position decisions at the next eligible execution open and
/// keep the resulting position until a later decision changes it.
pub fn run_single_asset_next_open_position_decision_batch(
    input: SingleAssetPositionDecisionBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    fn never_cancel() -> bool {
        false
    }
    fn ignore_candidate(_: usize) {}
    run_single_asset_next_open_position_decision_batch_with_control(
        input,
        usize::MAX,
        &never_cancel,
        &ignore_candidate,
    )
}

pub(crate) fn run_single_asset_next_open_position_decision_batch_with_control(
    input: SingleAssetPositionDecisionBatchInput,
    chunk_size: usize,
    canceled: &dyn Fn() -> bool,
    on_candidate_completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    let row_count = input.dates.len();
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    let asset = input.asset.trim().to_string();
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(input.candidates.len());
    let mut trusted_timelines = Vec::with_capacity(input.candidates.len());
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .is_some_and(|value| !value.trim().is_empty());
    let mut artifact_writer = if export_artifacts {
        Some(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input
                .artifact_run_id
                .as_deref()
                .unwrap_or("next_open_position_decision_batch"),
            input.candidates.len(),
        )?)
    } else {
        None
    };

    let effective_chunk_size = chunk_size.max(1);
    let candidate_total = input.candidates.len();
    for (candidate_index, candidate) in input.candidates.into_iter().enumerate() {
        if canceled() {
            return Err(SignalTimelineError::Canceled);
        }
        if candidate.entry_signal.len() != row_count
            || candidate.position_weight_series.len() != row_count
        {
            return Err(SignalTimelineError::InvalidLength);
        }
        for (row, target) in candidate.position_weight_series.iter().enumerate() {
            if target.is_infinite() {
                return Err(SignalTimelineError::InvalidDynamicTargetWeight { row });
            }
        }
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;
        let returns = session_return_series(&input.open, &input.close)?;
        let mut checkpoints = Vec::with_capacity(row_count * 2);
        for row in 0..row_count {
            let previous_target = row.checked_sub(1).and_then(|previous| {
                candidate.entry_signal[previous]
                    .then_some(candidate.position_weight_series[previous])
            });
            let apply = previous_target.filter(|target| target.is_finite());
            let reason = apply.map(|target| {
                if target > 0.0 {
                    "signed decision long open"
                } else if target < 0.0 {
                    "signed decision short open"
                } else {
                    "signed decision flat open"
                }
                .to_string()
            });
            checkpoints.push(TimelineCheckpointInput {
                date: input.dates[row].clone(),
                phase: "open".to_string(),
                returns: asset_return(&asset, returns.overnight[row]),
                actions: apply
                    .map(|target| TimelineActionInput {
                        action: "apply_position_decision".to_string(),
                        target_weights: weights(&asset, target),
                        reason,
                    })
                    .into_iter()
                    .collect(),
            });
            checkpoints.push(TimelineCheckpointInput {
                date: input.dates[row].clone(),
                phase: "close".to_string(),
                returns: asset_return(&asset, returns.intraday[row]),
                actions: Vec::new(),
            });
        }
        let mut summary = run_timeline_accounting(crate::timeline::TimelineAccountingInput {
            config: input.config.clone(),
            checkpoints,
        })?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result_timeline = if input.include_full_results && !export_artifacts {
            Some(summary.clone())
        } else {
            None
        };
        let result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: result_timeline,
        };
        if let Some(writer) = artifact_writer.as_mut() {
            writer.append_candidate(candidate_index, &result.candidate_id, &summary, None)?;
        } else {
            trusted_timelines.push(trusted_timeline_from_summary(&mut summary));
        }
        results.push(result);
        let completed = candidate_index + 1;
        if completed % effective_chunk_size == 0 || completed == candidate_total {
            on_candidate_completed(completed);
        }
    }
    let artifact_bundle = if export_artifacts {
        Some(
            artifact_writer
                .take()
                .ok_or_else(|| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is missing".to_string(),
                    )
                })?
                .finish()?,
        )
    } else {
        None
    };
    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines,
    })
}

fn combined_audit_rows(audits: &[(String, Value)]) -> Vec<BTreeMap<String, Value>> {
    let mut rows = Vec::new();
    for (candidate_id, audit) in audits {
        let Some(object) = audit.as_object() else {
            continue;
        };
        for (section, value) in object {
            if matches!(section.as_str(), "mappings" | "terminal_decisions") {
                if let Some(items) = value.as_array() {
                    for (index, item) in items.iter().enumerate() {
                        rows.push(BTreeMap::from([
                            (
                                "Backtest_id".to_string(),
                                Value::String(candidate_id.clone()),
                            ),
                            ("Section".to_string(), Value::String(section.clone())),
                            ("Row_index".to_string(), Value::from(index as u64)),
                            ("Payload".to_string(), Value::String(item.to_string())),
                        ]));
                    }
                }
            } else {
                rows.push(BTreeMap::from([
                    (
                        "Backtest_id".to_string(),
                        Value::String(candidate_id.clone()),
                    ),
                    ("Section".to_string(), Value::String(section.clone())),
                    ("Row_index".to_string(), Value::from(0_u64)),
                    ("Payload".to_string(), Value::String(value.to_string())),
                ]));
            }
        }
    }
    rows
}

fn slugify(value: &str) -> String {
    let mut out = String::new();
    let mut previous_underscore = false;
    for ch in value.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            previous_underscore = false;
        } else if !previous_underscore {
            out.push('_');
            previous_underscore = true;
        }
    }
    let trimmed = out.trim_matches('_').to_string();
    if trimmed.is_empty() {
        "signal_matrix".to_string()
    } else {
        trimmed
    }
}

pub fn run_single_asset_calendar_same_session_batch(
    input: CalendarSameSessionBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    let parsed_dates = input
        .dates
        .iter()
        .map(|date| parse_ymd(date))
        .collect::<Result<Vec<_>, _>>()?;
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(input.candidates.len());
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false);
    let mut artifact_writer = if export_artifacts {
        Some(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input
                .artifact_run_id
                .as_deref()
                .unwrap_or("calendar_same_session_matrix"),
            input.candidates.len(),
        )?)
    } else {
        None
    };

    for candidate in input.candidates {
        if !candidate.target_weight.is_finite() || candidate.target_weight < 0.0 {
            return Err(SignalTimelineError::InvalidTargetWeight);
        }
        let weekday =
            parse_weekday(&candidate.weekday).ok_or(SignalTimelineError::InvalidLength)?;
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        let summary = run_calendar_same_session_candidate(
            &input.config,
            &input.asset,
            &input.dates,
            &parsed_dates,
            &input.open,
            &input.close,
            candidate.ordinal,
            weekday,
            &candidate.months,
            candidate.target_weight,
        )?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: if input.include_full_results && !export_artifacts {
                Some(summary.clone())
            } else {
                None
            },
        };
        if let Some(writer) = artifact_writer.as_mut() {
            writer.append_candidate(results.len(), &result.candidate_id, &summary, None)?;
        }
        results.push(result);
    }
    let artifact_bundle = if export_artifacts {
        Some(
            artifact_writer
                .take()
                .ok_or_else(|| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is missing".to_string(),
                    )
                })?
                .finish()?,
        )
    } else {
        None
    };

    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines: Vec::new(),
    })
}

pub fn run_calendar_overlay_batch(
    input: CalendarOverlayBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    validate_overlay_input(&input)?;
    let parsed_dates = input
        .dates
        .iter()
        .map(|date| parse_ymd(date))
        .collect::<Result<Vec<_>, _>>()?;
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(input.candidates.len());
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false);
    let mut artifact_writer = if export_artifacts {
        Some(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input
                .artifact_run_id
                .as_deref()
                .unwrap_or("calendar_overlay_matrix"),
            input.candidates.len(),
        )?)
    } else {
        None
    };

    for candidate in input.candidates {
        let weekday =
            parse_weekday(&candidate.weekday).ok_or(SignalTimelineError::InvalidLength)?;
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        let summary = run_calendar_overlay_candidate(
            &input.config,
            &input.assets,
            &input.dates,
            &parsed_dates,
            &input.open,
            &input.close,
            &input.baseline_weights,
            &input.event_weights,
            candidate.ordinal,
            weekday,
            &candidate.months,
        )?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: if input.include_full_results && !export_artifacts {
                Some(summary.clone())
            } else {
                None
            },
        };
        if let Some(writer) = artifact_writer.as_mut() {
            writer.append_candidate(results.len(), &result.candidate_id, &summary, None)?;
        }
        results.push(result);
    }
    let artifact_bundle = if export_artifacts {
        Some(
            artifact_writer
                .take()
                .ok_or_else(|| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is missing".to_string(),
                    )
                })?
                .finish()?,
        )
    } else {
        None
    };

    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines: Vec::new(),
    })
}

pub fn run_reset_timer_batch(
    input: ResetTimerBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    validate_reset_timer_input(&input)?;
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(input.candidates.len());
    let export_artifacts = input
        .artifact_output_dir
        .as_ref()
        .map(|value| !value.trim().is_empty())
        .unwrap_or(false);
    let mut artifact_writer = if export_artifacts {
        Some(StreamingArtifactWriter::new(
            input.artifact_output_dir.as_deref().unwrap_or_default(),
            input
                .artifact_run_id
                .as_deref()
                .unwrap_or("reset_timer_matrix"),
            input.candidates.len(),
        )?)
    } else {
        None
    };
    let entry_phase = normalize_reset_phase(&input.entry_phase, "open")?;
    let restore_phase = normalize_reset_phase(&input.restore_phase, "close")?;
    let row_count = input.dates.len();

    for candidate in input.candidates {
        if candidate.entry_signal.len() != row_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        let summary = run_reset_timer_candidate(
            &input.config,
            &input.assets,
            &input.dates,
            &input.open,
            &input.close,
            &input.baseline_weights,
            &input.event_weights,
            &input.restore_weights,
            &candidate.entry_signal,
            input.entry_offset_bars,
            &entry_phase,
            candidate.hold_bars,
            &restore_phase,
        )?;
        let metrics = summary_metrics(&candidate_id, &summary, &input.config)?;
        let result = SingleAssetSignalCompactResult {
            candidate_id,
            resolved_params: candidate.resolved_params,
            final_equity: summary.final_equity,
            total_return: metrics.total_return,
            cagr: finite_or_zero(metrics.annualized_return),
            sharpe: finite_or_zero(metrics.sharpe),
            max_drawdown: metrics.max_drawdown,
            intraday_max_drawdown: summary.intraday_max_drawdown,
            days: summary.days,
            active_rebalances: summary.active_rebalances,
            average_turnover: summary.average_turnover,
            average_gross_exposure: summary.average_gross_exposure,
            exposure_ratio: summary_exposure_ratio(&summary),
            nonzero_return_days: summary_nonzero_return_days(&summary),
            result_validation: summary.result_validation.clone(),
            timeline: if input.include_full_results && !export_artifacts {
                Some(summary.clone())
            } else {
                None
            },
        };
        if let Some(writer) = artifact_writer.as_mut() {
            writer.append_candidate(results.len(), &result.candidate_id, &summary, None)?;
        }
        results.push(result);
    }
    let artifact_bundle = if export_artifacts {
        Some(
            artifact_writer
                .take()
                .ok_or_else(|| {
                    SignalTimelineError::ArtifactExport(
                        "managed artifact writer is missing".to_string(),
                    )
                })?
                .finish()?,
        )
    } else {
        None
    };

    Ok(SingleAssetSignalBatchSummary {
        candidate_count: results.len(),
        results,
        artifact_bundle,
        trusted_timelines: Vec::new(),
    })
}

#[allow(clippy::too_many_arguments)]
fn run_calendar_same_session_candidate(
    config: &TimelineAccountingConfig,
    asset: &str,
    dates: &[String],
    parsed_dates: &[(i32, u32, u32)],
    open: &[f64],
    close: &[f64],
    ordinal: i32,
    weekday: u32,
    months: &[u32],
    target_weight: f64,
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    let mut checkpoints = Vec::with_capacity(dates.len() * 2);
    let returns = session_return_series(open, close)?;
    for row_idx in 0..dates.len() {
        let is_entry = month_allowed(parsed_dates[row_idx].1, months)
            && is_nth_weekday_of_month(parsed_dates[row_idx], ordinal, weekday);
        let open_actions = if is_entry {
            vec![TimelineActionInput {
                action: "enter".to_string(),
                target_weights: weights(asset, target_weight),
                reason: Some("calendar same-session open entry".to_string()),
            }]
        } else {
            Vec::new()
        };
        let close_actions = if is_entry {
            vec![TimelineActionInput {
                action: "exit".to_string(),
                target_weights: BTreeMap::new(),
                reason: Some("calendar same-session close exit".to_string()),
            }]
        } else {
            Vec::new()
        };
        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "open".to_string(),
            returns: asset_return(asset, returns.overnight[row_idx]),
            actions: open_actions,
        });
        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "close".to_string(),
            returns: asset_return(asset, returns.intraday[row_idx]),
            actions: close_actions,
        });
    }

    Ok(run_timeline_accounting(
        crate::timeline::TimelineAccountingInput {
            config: config.clone(),
            checkpoints,
        },
    )?)
}

#[allow(clippy::too_many_arguments)]
fn run_calendar_overlay_candidate(
    config: &TimelineAccountingConfig,
    assets: &[String],
    dates: &[String],
    parsed_dates: &[(i32, u32, u32)],
    open: &BTreeMap<String, Vec<f64>>,
    close: &BTreeMap<String, Vec<f64>>,
    baseline_weights: &BTreeMap<String, f64>,
    event_weights: &BTreeMap<String, f64>,
    ordinal: i32,
    weekday: u32,
    months: &[u32],
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    let mut checkpoints = Vec::with_capacity(dates.len() * 2);
    let returns = session_returns_by_asset(assets, open, close)?;
    for row_idx in 0..dates.len() {
        let mut open_returns = BTreeMap::new();
        let mut close_returns = BTreeMap::new();
        for asset in assets {
            let series = returns
                .get(asset)
                .ok_or(SignalTimelineError::MissingAsset)?;
            let open_return = series.overnight[row_idx];
            let close_return = series.intraday[row_idx];
            open_returns.insert(asset.clone(), open_return);
            close_returns.insert(asset.clone(), close_return);
        }

        let is_entry = month_allowed(parsed_dates[row_idx].1, months)
            && is_nth_weekday_of_month(parsed_dates[row_idx], ordinal, weekday);
        let mut open_actions = vec![TimelineActionInput {
            action: "set_target_weights".to_string(),
            target_weights: baseline_weights.clone(),
            reason: Some("session open: restore baseline".to_string()),
        }];
        if is_entry {
            open_actions.push(TimelineActionInput {
                action: "set_target_weights".to_string(),
                target_weights: event_weights.clone(),
                reason: Some("event open: enter overlay".to_string()),
            });
        }
        let close_actions = if is_entry {
            vec![TimelineActionInput {
                action: "set_target_weights".to_string(),
                target_weights: baseline_weights.clone(),
                reason: Some("event close: restore baseline".to_string()),
            }]
        } else {
            Vec::new()
        };

        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "open".to_string(),
            returns: open_returns,
            actions: open_actions,
        });
        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "close".to_string(),
            returns: close_returns,
            actions: close_actions,
        });
    }

    Ok(run_timeline_accounting(
        crate::timeline::TimelineAccountingInput {
            config: config.clone(),
            checkpoints,
        },
    )?)
}

#[allow(clippy::too_many_arguments)]
fn run_reset_timer_candidate(
    config: &TimelineAccountingConfig,
    assets: &[String],
    dates: &[String],
    open: &BTreeMap<String, Vec<f64>>,
    close: &BTreeMap<String, Vec<f64>>,
    baseline_weights: &BTreeMap<String, f64>,
    event_weights: &BTreeMap<String, f64>,
    restore_weights: &BTreeMap<String, f64>,
    entry_signal: &[bool],
    entry_offset_bars: usize,
    entry_phase: &str,
    hold_bars: usize,
    restore_phase: &str,
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    let mut checkpoints = Vec::with_capacity(dates.len() * 2);
    let mut pending_restore_idx: Option<usize> = None;
    let returns = session_returns_by_asset(assets, open, close)?;
    for row_idx in 0..dates.len() {
        let mut open_returns = BTreeMap::new();
        let mut close_returns = BTreeMap::new();
        for asset in assets {
            let series = returns
                .get(asset)
                .ok_or(SignalTimelineError::MissingAsset)?;
            open_returns.insert(asset.clone(), series.overnight[row_idx]);
            close_returns.insert(asset.clone(), series.intraday[row_idx]);
        }

        let mut open_actions = Vec::new();
        let mut close_actions = Vec::new();
        if row_idx == 0 && !baseline_weights.is_empty() {
            let target = if entry_phase == "open" {
                &mut open_actions
            } else {
                &mut close_actions
            };
            target.push(TimelineActionInput {
                action: "set_target_weights".to_string(),
                target_weights: baseline_weights.clone(),
                reason: Some("baseline first session".to_string()),
            });
        }

        if row_idx >= entry_offset_bars {
            let signal_idx = row_idx - entry_offset_bars;
            if entry_signal[signal_idx] {
                let target = if entry_phase == "open" {
                    &mut open_actions
                } else {
                    &mut close_actions
                };
                target.push(TimelineActionInput {
                    action: "set_target_weights".to_string(),
                    target_weights: event_weights.clone(),
                    reason: Some("reset timer entry".to_string()),
                });
            }
        }

        if let Some(restore_idx) = pending_restore_idx {
            if restore_idx == row_idx {
                let target = if restore_phase == "open" {
                    &mut open_actions
                } else {
                    &mut close_actions
                };
                target.push(TimelineActionInput {
                    action: "set_target_weights".to_string(),
                    target_weights: restore_weights.clone(),
                    reason: Some("reset timer restore".to_string()),
                });
                pending_restore_idx = None;
            }
        }

        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "open".to_string(),
            returns: open_returns,
            actions: open_actions,
        });
        checkpoints.push(TimelineCheckpointInput {
            date: dates[row_idx].clone(),
            phase: "close".to_string(),
            returns: close_returns,
            actions: close_actions,
        });

        if entry_signal[row_idx] {
            let restore_idx = row_idx.saturating_add(hold_bars);
            pending_restore_idx = Some(restore_idx);
        }
    }

    Ok(run_timeline_accounting(
        crate::timeline::TimelineAccountingInput {
            config: config.clone(),
            checkpoints,
        },
    )?)
}

fn session_returns_by_asset(
    assets: &[String],
    open: &BTreeMap<String, Vec<f64>>,
    close: &BTreeMap<String, Vec<f64>>,
) -> Result<BTreeMap<String, SessionReturnSeries>, SignalTimelineError> {
    assets
        .iter()
        .map(|asset| {
            let open_series = open.get(asset).ok_or(SignalTimelineError::MissingAsset)?;
            let close_series = close.get(asset).ok_or(SignalTimelineError::MissingAsset)?;
            Ok((
                asset.clone(),
                session_return_series(open_series, close_series)?,
            ))
        })
        .collect()
}

fn validate_signal_input(
    input: &SingleAssetNextOpenSignalInput,
) -> Result<(), SignalTimelineError> {
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    if input.entry_signal.len() != input.dates.len() || input.exit_signal.len() != input.dates.len()
    {
        return Err(SignalTimelineError::InvalidLength);
    }
    if !input.target_weight.is_finite() || (!input.config.allow_short && input.target_weight < 0.0)
    {
        return Err(SignalTimelineError::InvalidTargetWeight);
    }
    Ok(())
}

fn validate_overlay_input(input: &CalendarOverlayBatchInput) -> Result<(), SignalTimelineError> {
    let row_count = input.dates.len();
    if row_count == 0 || input.assets.is_empty() {
        return Err(SignalTimelineError::InvalidLength);
    }
    for asset in &input.assets {
        if asset.trim().is_empty() {
            return Err(SignalTimelineError::MissingAsset);
        }
        let open = input
            .open
            .get(asset)
            .ok_or(SignalTimelineError::MissingAsset)?;
        let close = input
            .close
            .get(asset)
            .ok_or(SignalTimelineError::MissingAsset)?;
        if open.len() != row_count || close.len() != row_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        for (row, value) in open.iter().enumerate() {
            if !value.is_finite() {
                return Err(SignalTimelineError::NonFinitePrice { field: "open", row });
            }
        }
        for (row, value) in close.iter().enumerate() {
            if !value.is_finite() {
                return Err(SignalTimelineError::NonFinitePrice {
                    field: "close",
                    row,
                });
            }
        }
    }
    validate_weights(&input.baseline_weights)?;
    validate_weights(&input.event_weights)?;
    Ok(())
}

fn validate_reset_timer_input(input: &ResetTimerBatchInput) -> Result<(), SignalTimelineError> {
    if input.assets.is_empty() {
        return Err(SignalTimelineError::MissingAsset);
    }
    if input.dates.is_empty() {
        return Err(SignalTimelineError::InvalidLength);
    }
    let row_count = input.dates.len();
    for asset in &input.assets {
        if asset.trim().is_empty() {
            return Err(SignalTimelineError::MissingAsset);
        }
        let open = input
            .open
            .get(asset)
            .ok_or(SignalTimelineError::MissingAsset)?;
        let close = input
            .close
            .get(asset)
            .ok_or(SignalTimelineError::MissingAsset)?;
        if open.len() != row_count || close.len() != row_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        for (idx, value) in open.iter().enumerate() {
            if !value.is_finite() {
                return Err(SignalTimelineError::NonFinitePrice {
                    field: "open",
                    row: idx,
                });
            }
        }
        for (idx, value) in close.iter().enumerate() {
            if !value.is_finite() {
                return Err(SignalTimelineError::NonFinitePrice {
                    field: "close",
                    row: idx,
                });
            }
        }
    }
    normalize_reset_phase(&input.entry_phase, "open")?;
    normalize_reset_phase(&input.restore_phase, "close")?;
    Ok(())
}

fn normalize_reset_phase(value: &str, default_phase: &str) -> Result<String, SignalTimelineError> {
    let normalized = if value.trim().is_empty() {
        default_phase.to_string()
    } else {
        value.trim().to_ascii_lowercase()
    };
    if matches!(normalized.as_str(), "open" | "close") {
        Ok(normalized)
    } else {
        Err(SignalTimelineError::InvalidLength)
    }
}

fn validate_weights(weights: &BTreeMap<String, f64>) -> Result<(), SignalTimelineError> {
    for (asset, weight) in weights {
        if asset.trim().is_empty() {
            return Err(SignalTimelineError::MissingAsset);
        }
        if !weight.is_finite() {
            return Err(SignalTimelineError::InvalidTargetWeight);
        }
    }
    Ok(())
}

fn validate_common_series(
    asset: &str,
    dates: &[String],
    open: &[f64],
    close: &[f64],
) -> Result<(), SignalTimelineError> {
    let row_count = dates.len();
    if row_count == 0 || open.len() != row_count || close.len() != row_count {
        return Err(SignalTimelineError::InvalidLength);
    }
    if asset.trim().is_empty() {
        return Err(SignalTimelineError::MissingAsset);
    }
    for (row, value) in open.iter().enumerate() {
        if !value.is_finite() {
            return Err(SignalTimelineError::NonFinitePrice { field: "open", row });
        }
    }
    for (row, value) in close.iter().enumerate() {
        if !value.is_finite() {
            return Err(SignalTimelineError::NonFinitePrice {
                field: "close",
                row,
            });
        }
    }
    Ok(())
}

fn weights(asset: &str, value: f64) -> BTreeMap<String, f64> {
    let mut weights = BTreeMap::new();
    if value.abs() > 1e-12 {
        weights.insert(asset.to_string(), value);
    }
    weights
}

fn asset_return(asset: &str, value: f64) -> BTreeMap<String, f64> {
    BTreeMap::from([(asset.to_string(), value)])
}

fn month_allowed(month: u32, months: &[u32]) -> bool {
    months.is_empty() || months.contains(&month)
}

fn parse_ymd(date: &str) -> Result<(i32, u32, u32), SignalTimelineError> {
    let mut parts = date.split('-');
    let year = parts
        .next()
        .and_then(|value| value.parse::<i32>().ok())
        .ok_or(SignalTimelineError::InvalidLength)?;
    let month = parts
        .next()
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or(SignalTimelineError::InvalidLength)?;
    let day = parts
        .next()
        .and_then(|value| value.parse::<u32>().ok())
        .ok_or(SignalTimelineError::InvalidLength)?;
    if parts.next().is_some()
        || !(1..=12).contains(&month)
        || day == 0
        || day > days_in_month(year, month)
    {
        return Err(SignalTimelineError::InvalidLength);
    }
    Ok((year, month, day))
}

fn parse_weekday(value: &str) -> Option<u32> {
    match value.trim().to_ascii_lowercase().as_str() {
        "0" | "monday" | "mon" => Some(0),
        "1" | "tuesday" | "tue" | "tues" => Some(1),
        "2" | "wednesday" | "wed" => Some(2),
        "3" | "thursday" | "thu" | "thur" | "thurs" => Some(3),
        "4" | "friday" | "fri" => Some(4),
        "5" | "saturday" | "sat" => Some(5),
        "6" | "sunday" | "sun" => Some(6),
        _ => None,
    }
}

fn is_nth_weekday_of_month(date: (i32, u32, u32), ordinal: i32, weekday: u32) -> bool {
    if ordinal == 0 {
        return false;
    }
    let (year, month, day) = date;
    if weekday_monday0(year, month, day) != weekday {
        return false;
    }
    if ordinal > 0 {
        let first_weekday = weekday_monday0(year, month, 1);
        let first_target = 1 + ((weekday + 7 - first_weekday) % 7);
        return day == first_target + ((ordinal as u32 - 1) * 7);
    }
    let end_day = days_in_month(year, month);
    let end_weekday = weekday_monday0(year, month, end_day);
    let last_target = end_day - ((end_weekday + 7 - weekday) % 7);
    day == last_target - ((ordinal.unsigned_abs() - 1) * 7)
}

fn weekday_monday0(year: i32, month: u32, day: u32) -> u32 {
    let mut y = year;
    let mut m = month as i32;
    if m < 3 {
        m += 12;
        y -= 1;
    }
    let k = y % 100;
    let j = y / 100;
    let h = (day as i32 + ((13 * (m + 1)) / 5) + k + (k / 4) + (j / 4) + (5 * j)) % 7;
    ((h + 5) % 7) as u32
}

fn days_in_month(year: i32, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if is_leap_year(year) => 29,
        2 => 28,
        _ => 0,
    }
}

fn is_leap_year(year: i32) -> bool {
    (year % 4 == 0 && year % 100 != 0) || year % 400 == 0
}

fn summary_metrics(
    candidate_id: &str,
    summary: &TimelineAccountingSummary,
    config: &TimelineAccountingConfig,
) -> Result<EquityMetricRow, SignalTimelineError> {
    let equity = summary
        .daily_events
        .iter()
        .map(|event| event.equity_after_trade)
        .collect::<Vec<_>>();
    let session_labels = summary
        .daily_events
        .iter()
        .map(|event| {
            event
                .date
                .get(..10)
                .unwrap_or(event.date.as_str())
                .to_string()
        })
        .collect::<Vec<_>>();
    let summary = run_metrics_batch(MetricsBatchInput {
        time_unit: config.metric_time_unit,
        risk_free_rate: config.metric_risk_free_rate,
        backtest_ids: vec![candidate_id.to_string()],
        bah_equity: equity.clone(),
        equity,
        session_labels,
        close: vec![],
        trade_actions: vec![],
        trade_returns: vec![],
        position_size: vec![],
        group_start: vec![0],
        group_end: vec![summary.daily_events.len()],
    })?;
    summary
        .metrics
        .into_iter()
        .next()
        .ok_or(SignalTimelineError::InvalidLength)
}

fn finite_or_zero(value: f64) -> f64 {
    if value.is_finite() {
        value
    } else {
        0.0
    }
}

fn summary_exposure_ratio(summary: &TimelineAccountingSummary) -> f64 {
    if summary.daily_events.is_empty() {
        return 0.0;
    }
    summary
        .daily_events
        .iter()
        .filter(|event| event.gross_exposure > 1e-12)
        .count() as f64
        / summary.daily_events.len() as f64
}

fn summary_nonzero_return_days(summary: &TimelineAccountingSummary) -> usize {
    summary
        .daily_events
        .windows(2)
        .filter(|events| {
            simple_return(events[1].equity_after_trade, events[0].equity_after_trade).abs() > 1e-12
        })
        .count()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_streaming_summary() -> TimelineAccountingSummary {
        run_timeline_accounting(crate::timeline::TimelineAccountingInput {
            config: TimelineAccountingConfig::default(),
            checkpoints: vec![TimelineCheckpointInput {
                date: "2024-01-02".to_string(),
                phase: "open".to_string(),
                returns: BTreeMap::from([("AAA".to_string(), 0.0)]),
                actions: Vec::new(),
            }],
        })
        .expect("minimal summary should run")
    }

    #[test]
    fn single_asset_next_open_signal_produces_timeline_summary() {
        let summary = run_single_asset_next_open_signal_timeline(SingleAssetNextOpenSignalInput {
            config: TimelineAccountingConfig::default(),
            asset: "AAA".to_string(),
            dates: vec![
                "2024-01-02".to_string(),
                "2024-01-03".to_string(),
                "2024-01-04".to_string(),
            ],
            open: vec![100.0, 110.0, 120.0],
            close: vec![100.0, 115.0, 118.0],
            entry_signal: vec![true, false, false],
            exit_signal: vec![false, true, false],
            target_weight: 1.0,
        })
        .expect("signal timeline should run");

        assert_eq!(summary.days, 3);
        assert_eq!(summary.active_rebalances, 2);
        assert!(summary.final_equity > 100.0);
        assert_eq!(summary.events[2].actions[0].action, "enter");
        assert_eq!(summary.events[4].actions[0].action, "exit");
    }

    #[test]
    fn single_asset_next_open_signal_batch_returns_summary_results() {
        let input = SingleAssetSignalBatchInput {
            config: TimelineAccountingConfig::default(),
            asset: "AAA".to_string(),
            dates: vec![
                "2024-01-02".to_string(),
                "2024-01-03".to_string(),
                "2024-01-04".to_string(),
            ],
            open: vec![100.0, 110.0, 120.0],
            close: vec![100.0, 115.0, 118.0],
            include_full_results: false,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: vec![
                SingleAssetSignalCandidateInput {
                    candidate_id: "signal_probe:parameter_matrix:a".to_string(),
                    resolved_params: BTreeMap::from([("short".to_string(), "10".to_string())]),
                    entry_signal: vec![true, false, false],
                    exit_signal: vec![false, true, false],
                    target_weight: 1.0,
                },
                SingleAssetSignalCandidateInput {
                    candidate_id: "signal_probe:parameter_matrix:b".to_string(),
                    resolved_params: BTreeMap::from([("short".to_string(), "20".to_string())]),
                    entry_signal: vec![false, false, false],
                    exit_signal: vec![false, false, false],
                    target_weight: 1.0,
                },
            ],
        };

        let summary = run_single_asset_next_open_signal_batch(input).expect("batch should run");

        assert_eq!(summary.candidate_count, 2);
        assert_eq!(
            summary.results[0].candidate_id,
            "signal_probe:parameter_matrix:a"
        );
        assert_eq!(summary.results[0].active_rebalances, 2);
        assert_eq!(summary.results[1].final_equity, 100.0);
        assert!(summary
            .trusted_timelines
            .iter()
            .flat_map(|timeline| timeline.events.iter())
            .all(|event| !event.actions.is_empty()));
    }

    #[test]
    fn signed_position_decision_holds_and_reverses_at_next_open() {
        let mut config = TimelineAccountingConfig {
            allow_short: true,
            ..TimelineAccountingConfig::default()
        };
        config.simulated_account.allow_short_borrow = true;
        let input = SingleAssetPositionDecisionBatchInput {
            config,
            asset: "AAA".to_string(),
            dates: vec![
                "2024-01-02".to_string(),
                "2024-01-03".to_string(),
                "2024-01-04".to_string(),
            ],
            open: vec![100.0, 110.0, 120.0],
            close: vec![105.0, 115.0, 118.0],
            include_full_results: true,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: vec![SingleAssetPositionDecisionCandidateInput {
                candidate_id: "signal_probe:single_backtest:signed".to_string(),
                resolved_params: BTreeMap::new(),
                entry_signal: vec![true, true, true],
                position_weight_series: vec![1.0, -1.0, -1.0],
            }],
        };

        let summary = run_single_asset_next_open_position_decision_batch(input)
            .expect("signed position decision should run");
        let timeline = summary.results[0]
            .timeline
            .as_ref()
            .expect("full result should include timeline");

        assert!(timeline.events[0].actions.is_empty());
        assert_eq!(
            timeline.events[2].actions[0].action,
            "apply_position_decision"
        );
        assert_eq!(timeline.events[2].actions[0].target_weights["AAA"], 1.0);
        assert!(timeline.events[3].actions.is_empty());
        assert_eq!(
            timeline.events[4].actions[0].action,
            "apply_position_decision"
        );
        assert_eq!(timeline.events[4].actions[0].target_weights["AAA"], -1.0);
        assert_eq!(timeline.events[5].active_positions, 1);
    }

    #[test]
    fn next_open_position_decision_cancels_at_candidate_boundary() {
        use std::cell::Cell;

        let input = SingleAssetPositionDecisionBatchInput {
            config: TimelineAccountingConfig::default(),
            asset: "AAA".to_string(),
            dates: vec!["2024-01-02".to_string(), "2024-01-03".to_string()],
            open: vec![100.0, 101.0],
            close: vec![100.5, 101.5],
            include_full_results: false,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: vec![
                SingleAssetPositionDecisionCandidateInput {
                    candidate_id: "signal_probe:parameter_matrix:a".to_string(),
                    resolved_params: BTreeMap::new(),
                    entry_signal: vec![true, true],
                    position_weight_series: vec![1.0, 1.0],
                },
                SingleAssetPositionDecisionCandidateInput {
                    candidate_id: "signal_probe:parameter_matrix:b".to_string(),
                    resolved_params: BTreeMap::new(),
                    entry_signal: vec![true, true],
                    position_weight_series: vec![1.0, 1.0],
                },
            ],
        };
        let canceled = Cell::new(false);
        let result = run_single_asset_next_open_position_decision_batch_with_control(
            input,
            1,
            &|| canceled.get(),
            &|completed| {
                if completed == 1 {
                    canceled.set(true);
                }
            },
        );

        assert!(matches!(result, Err(SignalTimelineError::Canceled)));
    }

    #[test]
    fn single_asset_next_open_signal_batch_exports_parquet_bundle() {
        let output_dir =
            std::env::temp_dir().join(format!("lo2cin4bt_signal_bundle_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&output_dir);
        let input = SingleAssetSignalBatchInput {
            config: TimelineAccountingConfig::default(),
            asset: "AAA".to_string(),
            dates: vec![
                "2024-01-02".to_string(),
                "2024-01-03".to_string(),
                "2024-01-04".to_string(),
            ],
            open: vec![100.0, 110.0, 120.0],
            close: vec![100.0, 115.0, 118.0],
            include_full_results: true,
            artifact_output_dir: Some(output_dir.to_string_lossy().to_string()),
            artifact_run_id: Some("bundle test".to_string()),
            candidates: vec![SingleAssetSignalCandidateInput {
                candidate_id: "signal_probe:single_backtest:fixed".to_string(),
                resolved_params: BTreeMap::new(),
                entry_signal: vec![true, false, false],
                exit_signal: vec![false, true, false],
                target_weight: 1.0,
            }],
        };

        let summary = run_single_asset_next_open_signal_batch(input)
            .expect("signal batch artifact export should run");
        let bundle = summary.artifact_bundle.expect("bundle should be returned");

        assert_eq!(bundle.candidate_count, 1);
        assert!(bundle.bundle_paths.contains_key("equity_curve"));
        for path in bundle.bundle_paths.values() {
            assert!(std::path::Path::new(path).exists());
        }
        assert!(summary.results[0].timeline.is_none());
        let locator = bundle.locator_path.expect("locator should be returned");
        let manifest: Value = serde_json::from_slice(&std::fs::read(locator).unwrap()).unwrap();
        assert_eq!(
            manifest["candidates"][0]["tables"]["rebalance_trades"]["row_count"],
            2
        );
        let _ = std::fs::remove_dir_all(&output_dir);
    }

    #[test]
    fn streamed_writer_releases_each_candidate_before_next_candidate() {
        let output_dir = std::env::temp_dir().join(format!(
            "lo2cin4bt-streamed-writer-red-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&output_dir);
        let mut writer =
            StreamingArtifactWriter::new(output_dir.to_str().unwrap(), "streamed-writer-run", 2)
                .unwrap();
        let summary = minimal_streaming_summary();
        writer
            .append_candidate(0, "signal_probe:parameter_matrix:a", &summary, None)
            .unwrap();
        assert_eq!(writer.retained_detailed_candidate_count(), 0);
        let bundle = writer
            .append_candidate(1, "signal_probe:parameter_matrix:b", &summary, None)
            .unwrap();
        assert!(bundle.is_none());
        assert_eq!(writer.retained_detailed_candidate_count(), 0);
        let bundle = writer.finish().unwrap();
        assert_eq!(bundle.candidate_count, 2);
        let bundle_parts = bundle.bundle_parts.as_ref().unwrap();
        assert!(bundle_parts.values().all(|paths| paths.len() == 1));
        let locator = std::path::PathBuf::from(bundle.locator_path.unwrap());
        assert!(locator.is_file());
        assert_eq!(
            std::fs::read_dir(locator.parent().unwrap())
                .unwrap()
                .count(),
            12,
            "seven result tables, four ledger tables and one locator must be published"
        );
        let manifest: Value = serde_json::from_slice(&std::fs::read(&locator).unwrap()).unwrap();
        let candidates = manifest["candidates"].as_array().unwrap();
        let first_equity = candidates[0]["tables"]["equity_curve"]["path"]
            .as_str()
            .unwrap();
        let second_equity = candidates[1]["tables"]["equity_curve"]["path"]
            .as_str()
            .unwrap();
        assert_eq!(first_equity, second_equity);
        assert_eq!(
            candidates[0]["tables"]["equity_curve"]["row_count"],
            candidates[1]["tables"]["equity_curve"]["row_count"]
        );
        assert!(!output_dir.join(".streamed-writer-run.parts").exists());
        let _ = std::fs::remove_dir_all(&output_dir);
    }

    #[test]
    fn streamed_writer_drops_incomplete_temp_parts_on_cancel() {
        let output_dir = std::env::temp_dir().join(format!(
            "lo2cin4bt-streamed-writer-cancel-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&output_dir);
        {
            let mut writer = StreamingArtifactWriter::new(
                output_dir.to_str().unwrap(),
                "streamed-cancel-run",
                2,
            )
            .unwrap();
            writer
                .append_candidate(
                    0,
                    "signal_probe:parameter_matrix:a",
                    &minimal_streaming_summary(),
                    None,
                )
                .unwrap();
        }
        assert!(!output_dir.join("streamed-cancel-run_shared_parts").exists());
        assert!(!std::fs::read_dir(&output_dir).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .contains("parts.tmp")));
        let _ = std::fs::remove_dir_all(&output_dir);
    }

    #[test]
    fn signal_batch_rejects_missing_or_duplicate_candidate_identity() {
        let candidate = SingleAssetSignalCandidateInput {
            candidate_id: "signal_probe:parameter_matrix:short_10".to_string(),
            resolved_params: BTreeMap::new(),
            entry_signal: vec![false],
            exit_signal: vec![false],
            target_weight: 1.0,
        };
        let input = |candidates| SingleAssetSignalBatchInput {
            config: TimelineAccountingConfig::default(),
            asset: "AAA".to_string(),
            dates: vec!["2024-01-02".to_string()],
            open: vec![100.0],
            close: vec![100.0],
            include_full_results: false,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates,
        };

        let mut invalid = candidate.clone();
        invalid.candidate_id.clear();
        assert!(matches!(
            run_single_asset_next_open_signal_batch(input(vec![invalid])),
            Err(SignalTimelineError::InvalidCandidateId(_))
        ));
        assert!(matches!(
            run_single_asset_next_open_signal_batch(input(vec![candidate.clone(), candidate])),
            Err(SignalTimelineError::DuplicateCandidateId(_))
        ));
    }
}
