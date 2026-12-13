mod financial_result;
mod checkpoint_recipes;
pub(crate) use checkpoint_recipes::advance_reset_timer;
mod trusted_sources;
pub(crate) use trusted_sources::TrustedSignalTimeline;
#[cfg(test)]
use crate::arrow_table::{read_parquet as read_arrow_parquet};
use crate::artifact_tables::{shared_locator_manifest, SharedResultTableWriter};
use crate::candidate_identity::parse_candidate_id;
use crate::computed_fields::returns::{
    session_return_series, simple_return, ReturnSeriesError, SessionReturnSeries,
};
use crate::metrics::{run_metrics_batch, EquityMetricRow, MetricsBatchInput, MetricsError};
use crate::result_validator::ResultValidationReport;
use crate::timeline::{
    TimelineAccountingConfig, TimelineAccountingError,
    TimelineAccountingSummary, TimelineActionInput, TimelineCheckpointEvent,
    TimelineCheckpointInput,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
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
    #[serde(default)]
    pub hold_same_direction: bool,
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

pub(crate) struct CandidateAuditView<'a> {
    pub events: &'a dyn crate::timeline::event_sources::TimelineEventSource,
    pub rebalance_audit: &'a dyn crate::result_validator::ResultRowSource,
    pub rebalance_trades: &'a dyn crate::result_validator::ResultRowSource,
    pub validation: &'a mut crate::ResultValidationReport,
}

type CandidateObserver<'a> = dyn FnMut(
        usize,
        &str,
        CandidateAuditView<'_>,
        &mut SingleAssetSignalCompactResult,
    ) -> Result<Option<Value>, SignalTimelineError>
    + 'a;

fn trusted_timeline_from_summary(summary: &mut TimelineAccountingSummary) -> TrustedSignalTimeline {
    TrustedSignalTimeline::Inline {
        events: std::mem::take(&mut summary.events)
            .into_iter()
            .filter(|event| !event.actions.is_empty())
            .collect(),
        rebalance_audit: std::mem::take(&mut summary.result_tables.rebalance_audit),
        rebalance_trades: std::mem::take(&mut summary.result_tables.rebalance_trades),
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
    failed: bool,
    export_batch_bytes: usize,
    max_part_rows: usize,
    table_parts:BTreeMap<String,Vec<PathBuf>>,
    candidate_paths:BTreeMap<String,BTreeMap<String,PathBuf>>,
    metadata_bytes:usize,
    financial_scratch:Option<tempfile::TempDir>,
}

impl StreamingArtifactWriter {
    fn new(
        output_dir: &str,
        run_id: &str,
        expected_candidates: usize,
    ) -> Result<Self, SignalTimelineError> {
        if expected_candidates>65536 {return Err(SignalTimelineError::ArtifactExport("candidate metadata count budget exceeded".into()));}
        let output_dir = PathBuf::from(output_dir);
        fs::create_dir_all(&output_dir)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        let safe_run_id = slugify(run_id);
        // Run identity stays in the manifest. Repeating its readable slug in
        // both directory and filename exceeds Windows path limits.
        let directory_id = format!("{:x}", Sha256::digest(safe_run_id.as_bytes()));
        let stage_root =
            output_dir.join(format!(".{directory_id}.parts.tmp.{}", std::process::id()));
        let final_root = output_dir.join(format!("{directory_id}_shared_parts"));
        if stage_root.exists() || final_root.exists() {
            return Err(SignalTimelineError::ArtifactExport(
                "streaming artifact run path already exists".to_string(),
            ));
        }
        let financial_scratch=create_external_financial_scratch()?;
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
            failed: false,
            export_batch_bytes: 32 * 1024 * 1024,
            max_part_rows: 8_388_608,
            table_parts:BTreeMap::new(),
            candidate_paths:BTreeMap::new(),
            metadata_bytes:0,
            financial_scratch:Some(financial_scratch),
        })
    }

    fn candidate_spool_path(&self,index:usize)->Result<PathBuf,SignalTimelineError> {
        if index>=self.expected_candidates {return Err(SignalTimelineError::ArtifactExport("financial scratch candidate index outside declared batch".into()));}
        let owner=self.financial_scratch.as_ref().ok_or_else(||SignalTimelineError::ArtifactExport("financial scratch owner already released".into()))?;
        Ok(owner.path().join(index.to_string()))
    }

    #[cfg(test)]
    fn retained_detailed_candidate_count(&self) -> usize {
        0
    }

    #[cfg(test)]
    fn append_candidate(
        &mut self,
        candidate_index: usize,
        candidate_id: &str,
        summary: &TimelineAccountingSummary,
        audit: Option<&Value>,
    ) -> Result<Option<RustArtifactBundle>, SignalTimelineError> {
        self.append_candidate_with_control(candidate_index, candidate_id, summary, audit, &|| false, &|_, _| {})
    }

    fn append_candidate_with_control(
        &mut self,
        candidate_index: usize,
        candidate_id: &str,
        summary: &TimelineAccountingSummary,
        audit: Option<&Value>,
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(&str, usize),
    ) -> Result<Option<RustArtifactBundle>, SignalTimelineError> {
        let sources=["equity_curve","execution_equity_curve","holdings","rebalance_audit",
            "rebalance_trades","risk_gate_events","settlements","asset_trade_ledger",
            "asset_fill_ledger","asset_ledger_summary","asset_pnl_ledger"]
            .map(|name| (name,crate::result_validator::SliceResultRows(candidate_table_rows(summary,name))));
        let sources=sources.iter().map(|(name,source)|(*name,source as &dyn crate::result_validator::ResultRowSource)).collect::<Vec<_>>();
        self.append_candidate_sources(candidate_index,candidate_id,&sources,audit,canceled,progress)
    }

    pub(crate) fn append_spooled_candidate(
        &mut self,candidate_index:usize,candidate_id:&str,
        result:&crate::timeline::streamed_results::StreamedTimelineResult,
        audit:Option<&Value>,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),
    )->Result<Option<RustArtifactBundle>,SignalTimelineError> {
        if result.validation.status!="valid" {
            self.failed=true;
            return Err(SignalTimelineError::ArtifactExport("spooled result validation is not passed".into()));
        }
        let crate::trade_ledger::LedgerOutput::Staged(ledger)=&result.kernel.ledger else {
            return Err(SignalTimelineError::ArtifactExport("staged result requires complete staged ledger".into()));
        };
        let summary=crate::result_validator::SliceResultRows(&ledger.summary);
        let ledger_sources:[(&str,&dyn crate::result_validator::ResultRowSource);4]=[
            ("asset_trade_ledger",&ledger.cycles),("asset_fill_ledger",&ledger.fills),
            ("asset_ledger_summary",&summary),("asset_pnl_ledger",&ledger.pnl)];
        let mut sources=result.tables.iter().map(|(name,source)|(*name,source as &dyn crate::result_validator::ResultRowSource)).collect::<Vec<_>>();
        sources.extend(ledger_sources);
        self.append_candidate_sources(candidate_index,candidate_id,&sources,audit,canceled,progress)
    }

    fn append_candidate_sources(
        &mut self,candidate_index:usize,candidate_id:&str,
        sources:&[(&str,&dyn crate::result_validator::ResultRowSource)],audit:Option<&Value>,
        canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),
    )->Result<Option<RustArtifactBundle>,SignalTimelineError> {
        if self.failed {return Err(SignalTimelineError::ArtifactExport("shared result writer previously failed".into()));}
        // Until all tables and their counts are recorded, any early return must
        // poison publication, even when a caller subsequently invokes finish.
        self.failed=true;
        if canceled() { return Err(SignalTimelineError::Canceled); }
        if candidate_id.len()>65536 {return Err(SignalTimelineError::ArtifactExport("candidate identity byte budget exceeded".into()));}
        self.metadata_bytes=self.metadata_bytes.checked_add(candidate_id.len()+64).ok_or_else(||SignalTimelineError::ArtifactExport("candidate metadata byte budget overflow".into()))?;
        if self.metadata_bytes>64*1024*1024 {return Err(SignalTimelineError::ArtifactExport("candidate metadata byte budget exceeded".into()));}

        let mut written = 0usize;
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
        for (table_key,source) in sources {
            self.append_table_source(table_key,*source,candidate_id,canceled,progress,&mut written)?;
            tables.insert(table_key.to_string(),source.row_count());
        }
        if let Some(audit)=audit {
            let rows=combined_audit_rows(&[(candidate_id.to_string(),audit.clone())]);
            self.append_table_source("bar_time_audit",&crate::result_validator::SliceResultRows(&rows),candidate_id,canceled,progress,&mut written)?;
            tables.insert("bar_time_audit".into(),rows.len());
        }
        self.candidate_tables
            .insert(candidate_id.to_string(), tables);
        self.failed=false;
        Ok(None)
    }

    fn append_table_source(
        &mut self,table_key:&str,source:&dyn crate::result_validator::ResultRowSource,
        candidate_id:&str,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),written:&mut usize,
    )->Result<(),SignalTimelineError> {
            if canceled() {return Err(SignalTimelineError::Canceled);}
            let writers=self.table_writers.as_mut().ok_or_else(||SignalTimelineError::ArtifactExport("shared result table writers are already closed".into()))?;
            if source.row_count()>self.max_part_rows {return Err(SignalTimelineError::ArtifactExport("candidate table exceeds per-part row budget".into()));}
            if writers.get(table_key).is_some_and(|writer|writer.rows_written()>self.max_part_rows-source.row_count()) {
                writers.remove(table_key).expect("table writer exists").finish_with_progress(canceled,&|rows|progress("artifact_rows_verified",rows))
                    .map_err(|error|if error=="canceled" {SignalTimelineError::Canceled} else {SignalTimelineError::ArtifactExport(error)})?;
            }
            if !writers.contains_key(table_key) {
                let part=self.table_parts.get(table_key).map_or(0,Vec::len);
                let path=self.stage_root.join(if part==0 {format!("{table_key}.parquet")} else {format!("{table_key}.part{part}.parquet")});
                let writer=SharedResultTableWriter::create_from_source(&path,table_key,source,canceled)
                    .map_err(|error|if canceled() {SignalTimelineError::Canceled} else {SignalTimelineError::ArtifactExport(error)})?;
                self.table_parts.entry(table_key.into()).or_default().push(path);
                writers.insert(table_key.to_string(),writer);
            }
            let path=self.table_parts[table_key].last().expect("part exists").clone();
            let metadata_added=path.to_string_lossy().len()+table_key.len()+64;
            self.metadata_bytes=self.metadata_bytes.checked_add(metadata_added).ok_or_else(||SignalTimelineError::ArtifactExport("candidate metadata byte budget overflow".into()))?;
            if self.metadata_bytes>64*1024*1024 {return Err(SignalTimelineError::ArtifactExport("candidate metadata byte budget exceeded".into()));}
            self.candidate_paths.entry(candidate_id.into()).or_default().insert(table_key.into(),path);
            let mut batch=Vec::new();
            let mut batch_bytes=0;
            source.visit(&mut |row| {
                if canceled() {return Err(crate::result_validator::ResultValidationError("canceled".into()));}
                let mut row=row.clone();
                row.insert("Backtest_id".into(),Value::String(candidate_id.to_string()));
                let row_bytes=serialized_row_bytes(&row,self.export_batch_bytes)?;
                if !batch.is_empty() && row_bytes>self.export_batch_bytes-batch_bytes {
                    writers.get_mut(table_key).expect("shared result table writer exists").append(&batch)
                        .map_err(crate::result_validator::ResultValidationError)?;
                    *written+=batch.len();batch.clear();batch_bytes=0;progress("artifact_rows_written",*written);
                    if canceled() {return Err(crate::result_validator::ResultValidationError("canceled".into()));}
                }
                batch_bytes+=row_bytes;
                batch.push(row);
                if batch.len()==8192 || batch_bytes==self.export_batch_bytes {
                    writers.get_mut(table_key).expect("shared result table writer exists").append(&batch)
                        .map_err(crate::result_validator::ResultValidationError)?;
                    *written+=batch.len();batch.clear();batch_bytes=0;progress("artifact_rows_written",*written);
                }
                if canceled() {return Err(crate::result_validator::ResultValidationError("canceled".into()));}
                Ok(())
            }).map_err(|error|if canceled() {SignalTimelineError::Canceled} else {SignalTimelineError::ArtifactExport(error.to_string())})?;
            if !batch.is_empty() {
                writers.get_mut(table_key).expect("shared result table writer exists").append(&batch).map_err(SignalTimelineError::ArtifactExport)?;
                *written+=batch.len();progress("artifact_rows_written",*written);
            }
            if canceled() {return Err(SignalTimelineError::Canceled);}
        Ok(())
    }

    #[cfg(test)]
    fn finish(self) -> Result<RustArtifactBundle, SignalTimelineError> {
        self.finish_with_control(&||false)
    }

    fn finish_with_control(self,canceled:&dyn Fn()->bool)->Result<RustArtifactBundle,SignalTimelineError> {
        self.finish_with_progress(canceled,&|_,_|{})
    }
    fn finish_with_progress(mut self,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))->Result<RustArtifactBundle,SignalTimelineError> {
        if canceled() { return Err(SignalTimelineError::Canceled); }
        if self.failed || self.candidate_ids.len() != self.expected_candidates
            || self.candidate_tables.len() != self.expected_candidates {
            return Err(SignalTimelineError::ArtifactExport(
                "streaming artifact candidate count is incomplete".to_string(),
            ));
        }
        let writers = self.table_writers.take().ok_or_else(|| {
            SignalTimelineError::ArtifactExport(
                "shared result table writers are already closed".to_string(),
            )
        })?;
        for writer in writers.into_values() {
            writer
                .finish_with_progress(canceled,&|rows|progress("artifact_rows_verified",rows))
                .map_err(|error| if error == "canceled" { SignalTimelineError::Canceled }
                    else { SignalTimelineError::ArtifactExport(error) })?;
        }
        if canceled() { return Err(SignalTimelineError::Canceled); }
        let mut bundle_parts: BTreeMap<String, Vec<String>> = BTreeMap::new();
        for (table_key,parts) in &self.table_parts {
            bundle_parts.insert(table_key.clone(),parts.iter().map(|path| {
                self.final_root.join(path.file_name().expect("part has filename")).to_string_lossy().to_string()
            }).collect());
        }
        let bundle_paths = bundle_parts
            .iter()
            .filter_map(|(key, paths)| paths.first().map(|path| (key.clone(), path.clone())))
            .collect::<BTreeMap<_, _>>();
        let candidates = self
            .candidate_ids
            .iter()
            .map(|(candidate_id, original_index)| {
                let mut tables = BTreeMap::new();
                if let Some(candidate_tables) = self.candidate_tables.get(candidate_id) {
                    for (table_key, row_count) in candidate_tables {
                        let staged_path=&self.candidate_paths[candidate_id][table_key];
                        let path=self.final_root.join(staged_path.file_name().expect("part has filename")).to_string_lossy().to_string();
                        tables.insert(
                            table_key.clone(),
                            serde_json::json!({"path": path, "row_count": row_count}),
                        );
                    }
                }
                serde_json::json!({
                    "candidate_index": original_index,
                    "candidate_id": candidate_id,
                    "tables": tables,
                })
            })
            .collect::<Vec<_>>();
        let manifest = shared_locator_manifest(&self.run_id, &bundle_parts, candidates);
        let locator_stage_path = self.stage_root.join("candidate_detail_locator.json");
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
        if let Some(owner)=self.financial_scratch.take() {
            progress("artifact_scratch_cleanup",0);
            owner.close().map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
            progress("artifact_scratch_cleanup",1);
        }
        if canceled() { return Err(SignalTimelineError::Canceled); }
        fs::rename(&self.stage_root, &self.final_root)
            .map_err(|exc| SignalTimelineError::ArtifactExport(exc.to_string()))?;
        self.published = true;
        let locator_path = self.final_root.join("candidate_detail_locator.json");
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
            match recover_failed_artifact_stage_if_root_exists(
                &self.stage_root,
                std::path::Path::new("C:/Company"),
            ) {
                Ok(Some(_)) => {},
                Ok(None) => {
                    let _ = fs::remove_dir_all(&self.stage_root);
                },
                // Keep the original stage if recovery cannot be proved safe.
                Err(_) => {},
            }
        }
        let _ = &self.output_dir;
    }
}

fn serialized_row_bytes(row:&BTreeMap<String,Value>,limit:usize)->Result<usize,crate::result_validator::ResultValidationError> {
    struct Counter {bytes:usize,limit:usize}
    impl std::io::Write for Counter {
        fn write(&mut self,bytes:&[u8])->std::io::Result<usize> {
            if bytes.len()>self.limit-self.bytes {return Err(std::io::Error::other("artifact row exceeds serialized byte budget"));}
            self.bytes+=bytes.len();Ok(bytes.len())
        }
        fn flush(&mut self)->std::io::Result<()> {Ok(())}
    }
    let mut counter=Counter {bytes:0,limit};
    serde_json::to_writer(&mut counter,row).map_err(|error|crate::result_validator::ResultValidationError(error.to_string()))?;
    Ok(counter.bytes)
}

// Returns Ok(None) when the optional recovery root does not exist on this host
// (for example on Linux, macOS, or external Windows installations) or when the
// stage path is outside that root. Non-NotFound errors remain fail-closed.
fn recover_failed_artifact_stage_if_root_exists(
    stage: &std::path::Path,
    company: &std::path::Path,
) -> Result<Option<PathBuf>, String> {
    match company.canonicalize() {
        Ok(_) => recover_failed_artifact_stage(stage, company),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.to_string()),
    }
}

// None means a verified path outside Company. Any inability to verify a path
// returns an error, so Drop preserves the original stage instead of deleting it.
fn recover_failed_artifact_stage(stage:&std::path::Path,company:&std::path::Path)->Result<Option<PathBuf>,String> {
    let company=company.canonicalize().map_err(|error|error.to_string())?;
    if !stage.exists() {return Ok(Some(stage.to_path_buf()));}
    let source=stage.canonicalize().map_err(|error|error.to_string())?;
    let relative=match source.strip_prefix(&company) {Ok(relative)=>relative,Err(_)=>return Ok(None)};
    if relative.as_os_str().is_empty() || relative.starts_with(".trash") {return Err("invalid Company recovery source".into());}
    let trash=company.join(".trash");
    fs::create_dir_all(&trash).map_err(|error|error.to_string())?;
    let trash=trash.canonicalize().map_err(|error|error.to_string())?;
    if !trash.starts_with(&company) {return Err("recovery holding root escaped Company".into());}
    let now=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_err(|error|error.to_string())?.as_millis();
    for offset in 0..1024 {
        let date=chrono::DateTime::<chrono::Utc>::from_timestamp_millis((now+offset) as i64).ok_or("invalid recovery timestamp")?;
        let holding=trash.join(date.format("%Y%m%d-%H%M%S%3f").to_string());
        match fs::create_dir(&holding) {
            Ok(())=>{},Err(error) if error.kind()==std::io::ErrorKind::AlreadyExists=>continue,
            Err(error)=>return Err(error.to_string()),
        }
        let target=holding.join(relative);
        fs::create_dir_all(target.parent().ok_or("missing recovery parent")?).map_err(|error|error.to_string())?;
        if target.exists() {return Err("recovery entry already exists".into());}
        let parent=target.parent().unwrap().canonicalize().map_err(|error|error.to_string())?;
        if !parent.starts_with(&trash) {return Err("recovery target escaped holding root".into());}
        fs::rename(&source,&target).map_err(|error|error.to_string())?;
        let file=std::fs::OpenOptions::new().write(true).create_new(true).open(holding.join("recovery.json")).map_err(|error|error.to_string())?;
        serde_json::to_writer(file,&serde_json::json!({"source":source,"recovery":target,"reason":"unpublished result artifact stage"})).map_err(|error|error.to_string())?;
        return Ok(Some(target));
    }
    Err("no collision-free recovery timestamp".into())
}

/// Dispose consumed financial detail in bounded prefixes, after all readers/exporters finish.
/// Cleanup must finish even when cancellation is requested; progress measures actual dropped rows.
fn release_result_rows<T>(rows: &mut Vec<T>, total: &mut usize, progress: &dyn Fn(&str, usize)) {
        while !rows.is_empty() {
            let count = rows.len().min(8_192);
            rows.truncate(rows.len() - count);
            *total += count;
            progress("result_release_rows", *total);
        }
    }

fn release_timeline_summary_with_progress(
    summary: &mut TimelineAccountingSummary,
    progress: &dyn Fn(&str, usize),
) {
    let mut total = 0;
    release_result_rows(&mut summary.events, &mut total, progress);
    release_result_rows(&mut summary.daily_events, &mut total, progress);
    release_result_rows(&mut summary.risk_gate_events, &mut total, progress);
    release_result_rows(&mut summary.settlement_events, &mut total, progress);
    let tables = &mut summary.result_tables;
    for rows in [&mut tables.equity_curve, &mut tables.execution_equity_curve,
        &mut tables.holdings, &mut tables.rebalance_audit, &mut tables.rebalance_trades,
        &mut tables.risk_gate_events, &mut tables.settlements, &mut tables.asset_trade_ledger,
        &mut tables.asset_fill_ledger, &mut tables.asset_ledger_summary, &mut tables.asset_pnl_ledger] {
        release_result_rows(rows, &mut total, progress);
    }
}

fn candidate_table_rows<'a>(
    summary: &'a TimelineAccountingSummary,
    table_key: &str,
) -> &'a [BTreeMap<String, Value>] {
    match table_key {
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
        _ => &[],
    }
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
    validate_signal_input(&input, &input.config)?;
    let returns = std::sync::Arc::new(session_return_series(&input.open, &input.close)?);
    run_single_asset_next_open_signal_timeline_with_returns(input, returns)
}

fn run_single_asset_next_open_signal_timeline_with_returns(
    mut input: SingleAssetNextOpenSignalInput,
    returns: std::sync::Arc<SessionReturnSeries>,
) -> Result<TimelineAccountingSummary, SignalTimelineError> {
    let config=std::sync::Arc::new(std::mem::take(&mut input.config));
    Ok(crate::timeline::run_timeline_accounting_with_control(build_next_open_signal_input(input,returns,config,1),&||false,&|_,_|{})?)
}

struct NextOpenSignalCheckpointSource {
    input:SingleAssetNextOpenSignalInput,
    returns:std::sync::Arc<SessionReturnSeries>,
    order:Vec<usize>,
    decision_lag:usize,
}
impl crate::timeline::checkpoint_sources::OrderedCheckpointSource for NextOpenSignalCheckpointSource {
    fn len(&self)->usize {self.order.len()}
    fn iter(&self)->Box<dyn Iterator<Item=Result<TimelineCheckpointInput,TimelineAccountingError>>+'_> {
        Box::new(self.order.iter().map(|index| {
            let row=*index/2;let open=*index%2==0;
            let asset=self.input.asset.trim();let mut actions=Vec::new();
            if let Some(decision_row) = open.then(||row.checked_sub(self.decision_lag)).flatten() {
                if self.input.entry_signal[decision_row] {actions.push(TimelineActionInput {
                    action:"enter".into(),target_weights:weights(asset,self.input.target_weight),reason:Some(format!("entry +{} open",self.decision_lag)),
                });}
                if self.input.exit_signal[decision_row] {actions.push(TimelineActionInput {
                    action:"exit".into(),target_weights:BTreeMap::new(),reason:Some(format!("exit +{} open",self.decision_lag)),
                });}
            }
            Ok(TimelineCheckpointInput {date:self.input.dates[row].clone(),phase:if open {"open"} else {"close"}.into(),
                returns:asset_return(asset,if open {self.returns.overnight[row]} else {self.returns.intraday[row]}),actions})
        }))
    }
}
fn build_next_open_signal_input(mut input:SingleAssetNextOpenSignalInput,returns:std::sync::Arc<SessionReturnSeries>,config:std::sync::Arc<TimelineAccountingConfig>,decision_lag:usize)
    ->crate::timeline::checkpoint_sources::TimelineExecutionInput {
    let order=checkpoint_recipes::stable_checkpoint_order(&input.dates);
    // Stable compact indices retain the old ordering even for duplicate dates;
    // each financial checkpoint is constructed only when its iterator requests it.
    drop(std::mem::take(&mut input.open));drop(std::mem::take(&mut input.close));
    crate::timeline::checkpoint_sources::TimelineExecutionInput::Sequential {config,
        source:Box::new(NextOpenSignalCheckpointSource {input,returns,order,decision_lag})}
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
    candidate_observer: Option<&mut CandidateObserver<'_>>,
    artifact_writer: Option<Rc<RefCell<StreamingArtifactWriter>>>,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    run_single_asset_signal_batch_with_decision_lag(input, chunk_size, canceled,
        on_candidate_completed, candidate_observer, artifact_writer, 1)
}

pub(crate) fn run_single_asset_signal_batch_with_decision_lag(
    input: SingleAssetSignalBatchInput,
    chunk_size: usize,
    canceled: &dyn Fn() -> bool,
    on_candidate_completed: &dyn Fn(usize),
    mut candidate_observer: Option<&mut CandidateObserver<'_>>,
    artifact_writer: Option<Rc<RefCell<StreamingArtifactWriter>>>,
    decision_lag: usize,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    if decision_lag > 1 { return Err(SignalTimelineError::InvalidLength); }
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
    let returns = std::sync::Arc::new(session_return_series(&input.open, &input.close)?);
    let shared_config=std::sync::Arc::new(input.config);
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
            config: TimelineAccountingConfig::default(),
            asset: input.asset.clone(),
            dates: input.dates.clone(),
            open: input.open.clone(),
            close: input.close.clone(),
            entry_signal: candidate.entry_signal,
            exit_signal: candidate.exit_signal,
            target_weight: candidate.target_weight,
        };
        validate_signal_input(&timeline_input, &shared_config)?;
        let include_inline = input.include_full_results && !export_artifacts;
        let staged = artifact_writer.is_some() && !include_inline;
        let spool=if staged {Some(artifact_writer.as_ref().unwrap().borrow().candidate_spool_path(candidate_index)?)} else {None};
        let mut summary=financial_result::CandidateFinancialResult::run(
            build_next_open_signal_input(timeline_input,returns.clone(),shared_config.clone(),decision_lag),spool.as_deref(),canceled,&|_,_|{})?;
        let mut result=summary.compact(candidate_id,candidate.resolved_params,&shared_config, include_inline)?;
        let audit = if let Some(observer) = candidate_observer.as_deref_mut() {
            let candidate_id_for_observer = result.candidate_id.clone();
            summary.observe(observer,candidate_index,&candidate_id_for_observer,&mut result)?
        } else {
            None
        };
        if let Some(writer) = artifact_writer.as_ref() {
            summary.append_with_audit(&mut writer.borrow_mut(),candidate_index,&result.candidate_id,
                audit.as_ref(),canceled,&|_,_|{})?;
        }
        if candidate_observer.is_none() {
            trusted_timelines[candidate_index]=Some(summary.release_to_trusted(&|_,_|{})?);
        } else {summary.release(&|_,_|{})?;}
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
                .finish_with_progress(canceled,&|_,_|on_candidate_completed(candidate_total))?,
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
    run_single_asset_preopen_position_decision_batch(input, true)
}

pub(crate) fn run_single_asset_preopen_position_decision_batch(
    input: SingleAssetPositionDecisionBatchInput,
    flatten_at_close: bool,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    let row_count = input.dates.len();
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    let asset = input.asset.trim().to_string();
    let returns = std::sync::Arc::new(session_return_series(&input.open, &input.close)?);
    let context=checkpoint_recipes::SingleAssetCheckpointContext::new(asset,input.dates,returns);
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

    let shared_config=std::sync::Arc::new(input.config);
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
        let financial_input=context.position(shared_config.clone(),candidate.entry_signal,
            candidate.position_weight_series,candidate.hold_same_direction,false,flatten_at_close,&||false)?;
        let spool=artifact_writer.as_ref().map(|writer|writer.candidate_spool_path(results.len())).transpose()?;
        let mut summary=financial_result::CandidateFinancialResult::run(financial_input,spool.as_deref(),&||false,&|_,_|{})?;
        let result=summary.compact(candidate_id,candidate.resolved_params,&shared_config,
            input.include_full_results && !export_artifacts)?;
        if let Some(writer)=artifact_writer.as_mut() {
            summary.append(writer,results.len(),&result.candidate_id,&||false,&|_,_|{})?;
        } else {
            trusted_timelines.push(summary.take_inline_trusted()?);
        }
        summary.release(&|_,_|{})?;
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
                .finish_with_control(&||false)?,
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
    let mut dates=Some(input.dates);
    let shared_config=std::sync::Arc::new(input.config);
    let mut context=None;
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
        if context.is_none() {
            let returns=std::sync::Arc::new(session_return_series(&input.open,&input.close)?);
            context=Some(checkpoint_recipes::SingleAssetCheckpointContext::new(asset.clone(),dates.take().unwrap(),returns));
        }
        let financial_input=context.as_ref().unwrap().position(shared_config.clone(),candidate.entry_signal,
            candidate.position_weight_series,candidate.hold_same_direction,true,false,canceled)?;
        let spool=artifact_writer.as_ref().map(|writer|writer.candidate_spool_path(candidate_index)).transpose()?;
        let mut summary=financial_result::CandidateFinancialResult::run(financial_input,spool.as_deref(),canceled,&|_,_|{})?;
        let result=summary.compact(candidate_id,candidate.resolved_params,&shared_config,
            input.include_full_results && !export_artifacts)?;
        if let Some(writer)=artifact_writer.as_mut() {
            summary.append(writer,candidate_index,&result.candidate_id,canceled,&|_,_|{})?;
        } else {
            trusted_timelines.push(summary.take_inline_trusted()?);
        }
        summary.release(&|_,_|{})?;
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
                .finish_with_progress(canceled,&|_,_|on_candidate_completed(candidate_total))?,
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
    run_single_asset_calendar_same_session_batch_with_control(input, &||false, &|_, _|{}, &|_|{})
}

pub(crate) fn run_single_asset_calendar_same_session_batch_with_control(
    mut input: CalendarSameSessionBatchInput,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize),
    completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    if canceled() { return Err(SignalTimelineError::Canceled); }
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

    let shared_config=std::sync::Arc::new(input.config);
    let mut context=None;
    for candidate in input.candidates {
        if canceled() { return Err(SignalTimelineError::Canceled); }
        if !candidate.target_weight.is_finite() || candidate.target_weight < 0.0 {
            return Err(SignalTimelineError::InvalidTargetWeight);
        }
        let weekday =
            parse_weekday(&candidate.weekday).ok_or(SignalTimelineError::InvalidLength)?;
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        if context.is_none() {
            let returns=BTreeMap::from([(input.asset.clone(),session_return_series(&input.open,&input.close)?)]);
            context=Some(checkpoint_recipes::MultiAssetCheckpointContext::new(vec![input.asset.clone()],std::mem::take(&mut input.dates),returns));
        }
        let financial_input=context.as_ref().unwrap().calendar(shared_config.clone(),&parsed_dates,
            candidate.ordinal,weekday,&candidate.months,checkpoint_recipes::CalendarRecipe::SameSession {target_weight:candidate.target_weight},canceled,progress)?;
        let spool=artifact_writer.as_ref().map(|writer|writer.candidate_spool_path(results.len())).transpose()?;
        let summary=financial_result::CandidateFinancialResult::run(financial_input,spool.as_deref(),canceled,progress)?;
        let result=summary.compact(candidate_id,candidate.resolved_params,&shared_config,input.include_full_results && !export_artifacts)?;
        let export_result=if let Some(writer)=artifact_writer.as_mut() {
            summary.append(writer,results.len(),&result.candidate_id,canceled,progress)
        } else {Ok(None)};
        summary.release(progress)?;
        export_result?;
        results.push(result);
        completed(results.len());
        if canceled() { return Err(SignalTimelineError::Canceled); }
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
                .finish_with_progress(canceled,progress)?,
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

/// Execute frozen auction actions with the normal timeline, validator and artifact writer.
#[allow(clippy::too_many_arguments)]
pub(crate) fn run_scheduled_overlay(
    config: TimelineAccountingConfig, assets: Vec<String>, dates: Vec<String>,
    open: &BTreeMap<String, Vec<f64>>, close: &BTreeMap<String, Vec<f64>>,
    actions: Vec<[Vec<TimelineActionInput>;2]>, candidate_id: String,
    directory: Option<String>, run_id: Option<String>,
    opening_anchor: Option<String>,
    receipt_years: Option<u32>,
) -> Result<(SingleAssetSignalBatchSummary, Option<Value>), SignalTimelineError> {
    let returns = session_returns_by_asset(&assets, open, close)?;
    let context = checkpoint_recipes::MultiAssetCheckpointContext::new(assets, dates, returns);
    let config = std::sync::Arc::new(config);
    let input = context.scheduled(config.clone(), actions, opening_anchor.as_ref().map(|_|close))?;
    let receipts = receipt_years.map(|years| crate::timeline::weight_replay::verify_restarts(&input,years)).transpose()?;
    let mut writer = directory.as_deref().map(|dir| StreamingArtifactWriter::new(dir,
        run_id.as_deref().unwrap_or(&candidate_id), 1)).transpose()?;
    let spool = writer.as_ref().map(|w| w.candidate_spool_path(0)).transpose()?;
    let result = financial_result::CandidateFinancialResult::run(input, spool.as_deref(), &||false, &|_,_|{})?;
    if let Some(replay) = &receipts {
        let daily=serde_json::to_value(result.daily_events()).map_err(|err|SignalTimelineError::ArtifactExport(err.to_string()))?;
        if replay["daily"] != daily {
            let first=replay["daily"].as_array().and_then(|rows|rows.iter().enumerate().find(|(i,v)|daily[*i]!=**v).map(|(i,_)|i));
            return Err(SignalTimelineError::ArtifactExport(format!("restart daily ledger diverged at row {first:?}")));
        }
    }
    let compact = result.compact_with_anchor(candidate_id, BTreeMap::new(), &config, writer.is_none(),opening_anchor.as_deref())?;
    if let Some(w) = writer.as_mut() { result.append(w, 0, &compact.candidate_id, &||false, &|_,_|{})?; }
    result.release(&|_,_|{})?;
    let artifact_bundle = writer.map(|w|w.finish_with_progress(&||false,&|_,_|{})).transpose()?;
    Ok((SingleAssetSignalBatchSummary{candidate_count:1,results:vec![compact],artifact_bundle,trusted_timelines:Vec::new()},receipts))
}

pub fn run_calendar_overlay_batch(
    input: CalendarOverlayBatchInput,
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    run_calendar_overlay_batch_with_control(input, &||false, &|_, _|{}, &|_|{})
}

pub(crate) fn run_calendar_overlay_batch_with_control(
    mut input: CalendarOverlayBatchInput,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize),
    completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    if canceled() { return Err(SignalTimelineError::Canceled); }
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

    let shared_config=std::sync::Arc::new(input.config);
    let mut context=None;
    for candidate in input.candidates {
        if canceled() { return Err(SignalTimelineError::Canceled); }
        let weekday =
            parse_weekday(&candidate.weekday).ok_or(SignalTimelineError::InvalidLength)?;
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        if context.is_none() {
            let returns=session_returns_by_asset(&input.assets,&input.open,&input.close)?;
            context=Some(checkpoint_recipes::MultiAssetCheckpointContext::new(input.assets.clone(),std::mem::take(&mut input.dates),returns));
        }
        let financial_input=context.as_ref().unwrap().calendar(shared_config.clone(),&parsed_dates,
            candidate.ordinal,weekday,&candidate.months,checkpoint_recipes::CalendarRecipe::Overlay {
                baseline:input.baseline_weights.clone(),event:input.event_weights.clone(),
            },canceled,progress)?;
        let spool=artifact_writer.as_ref().map(|writer|writer.candidate_spool_path(results.len())).transpose()?;
        let summary=financial_result::CandidateFinancialResult::run(financial_input,spool.as_deref(),canceled,progress)?;
        let result=summary.compact(candidate_id,candidate.resolved_params,&shared_config,input.include_full_results && !export_artifacts)?;
        let export_result=if let Some(writer)=artifact_writer.as_mut() {
            summary.append(writer,results.len(),&result.candidate_id,canceled,progress)
        } else {Ok(None)};
        summary.release(progress)?;
        export_result?;
        results.push(result);
        completed(results.len());
        if canceled() { return Err(SignalTimelineError::Canceled); }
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
                .finish_with_progress(canceled,progress)?,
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
    run_reset_timer_batch_with_control(input, &||false, &|_, _|{}, &|_|{})
}

pub(crate) fn run_reset_timer_batch_with_control(
    mut input: ResetTimerBatchInput,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize),
    completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    let candidates = std::mem::take(&mut input.candidates);
    let candidate_count = candidates.len();
    run_reset_timer_batch_with_candidates(
        input, candidate_count, candidates.into_iter().map(Ok), canceled, progress, completed,
    )
}

/// Candidate signals are supplied only when the prior candidate's accounting,
/// validation, output and cleanup have completed. The public eager input uses
/// the same kernel; CONFIG callers can supply a lazy iterator without retaining
/// one history-sized signal vector per parameter combination.
pub(crate) fn run_reset_timer_batch_with_candidates(
    mut input: ResetTimerBatchInput,
    candidate_count: usize,
    candidates: impl IntoIterator<Item = Result<ResetTimerCandidateInput, SignalTimelineError>>,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(&str, usize),
    completed: &dyn Fn(usize),
) -> Result<SingleAssetSignalBatchSummary, SignalTimelineError> {
    if canceled() { return Err(SignalTimelineError::Canceled); }
    validate_reset_timer_input(&input)?;
    let mut seen_ids = HashSet::new();
    let mut results = Vec::with_capacity(candidate_count);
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
            candidate_count,
        )?)
    } else {
        None
    };
    let entry_phase = normalize_reset_phase(&input.entry_phase, "open")?;
    let restore_phase = normalize_reset_phase(&input.restore_phase, "close")?;
    let row_count = input.dates.len();

    if !input.candidates.is_empty() {
        return Err(SignalTimelineError::InvalidLength);
    }
    let shared_config=std::sync::Arc::new(input.config);
    let mut context=None;
    for candidate in candidates {
        if results.len() >= candidate_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        let candidate = candidate?;
        if canceled() { return Err(SignalTimelineError::Canceled); }
        if candidate.entry_signal.len() != row_count {
            return Err(SignalTimelineError::InvalidLength);
        }
        let candidate_id = register_candidate_id(candidate.candidate_id, &mut seen_ids)?;

        if context.is_none() {
            let returns=session_returns_by_asset(&input.assets,&input.open,&input.close)?;
            context=Some(checkpoint_recipes::MultiAssetCheckpointContext::new(input.assets.clone(),std::mem::take(&mut input.dates),returns));
        }
        let financial_input=context.as_ref().unwrap().timer(shared_config.clone(),input.baseline_weights.clone(),
            input.event_weights.clone(),input.restore_weights.clone(),&candidate.entry_signal,input.entry_offset_bars,
            &entry_phase,candidate.hold_bars,&restore_phase,canceled,progress)?;
        let spool=artifact_writer.as_ref().map(|writer|writer.candidate_spool_path(results.len())).transpose()?;
        let summary=financial_result::CandidateFinancialResult::run(financial_input,spool.as_deref(),canceled,progress)?;
        let result=summary.compact(candidate_id,candidate.resolved_params,&shared_config,input.include_full_results && !export_artifacts)?;
        let export_result=if let Some(writer)=artifact_writer.as_mut() {
            summary.append(writer,results.len(),&result.candidate_id,canceled,progress)
        } else {Ok(None)};
        summary.release(progress)?;
        export_result?;
        results.push(result);
        completed(results.len());
        if canceled() { return Err(SignalTimelineError::Canceled); }
    }
    if results.len() != candidate_count {
        return Err(SignalTimelineError::InvalidLength);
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
                .finish_with_progress(canceled,progress)?,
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
    config: &TimelineAccountingConfig,
) -> Result<(), SignalTimelineError> {
    validate_common_series(&input.asset, &input.dates, &input.open, &input.close)?;
    if input.entry_signal.len() != input.dates.len() || input.exit_signal.len() != input.dates.len()
    {
        return Err(SignalTimelineError::InvalidLength);
    }
    if !input.target_weight.is_finite() || (!config.allow_short && input.target_weight < 0.0)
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

pub(crate) fn parse_weekday(value: &str) -> Option<u32> {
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

pub(crate) fn is_nth_weekday_of_month(date: (i32, u32, u32), ordinal: i32, weekday: u32) -> bool {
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

fn metrics_from_daily_events(candidate_id:&str,daily_events:&[crate::timeline::TimelineDailyEvent],config:&TimelineAccountingConfig,opening_anchor:Option<&str>)->Result<EquityMetricRow,SignalTimelineError> {
    let mut equity = daily_events
        .iter()
        .map(|event| event.equity_after_trade)
        .collect::<Vec<_>>();
    let mut session_labels = daily_events
        .iter()
        .map(|event| {
            event
                .date
                .get(..10)
                .unwrap_or(event.date.as_str())
                .to_string()
        })
        .collect::<Vec<_>>();
    if let Some(label)=opening_anchor {
        if session_labels.first().is_none_or(|first|label>=first.as_str()){return Err(SignalTimelineError::InvalidLength)}
        equity.insert(0,config.starting_equity);
        session_labels.insert(0,label.to_owned());
    }
    let count=equity.len();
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
        group_end: vec![count],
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

#[cfg(test)]
mod tests {
    use super::*;

    fn minimal_streaming_summary() -> TimelineAccountingSummary {
        crate::timeline::run_timeline_accounting(crate::timeline::TimelineAccountingInput {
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
    fn spooled_kernel_exports_same_full_parquet_and_locator_as_inline_results() {
        use crate::timeline::streamed_results::{run_timeline_to_spool,ReplayBudget};
                let directory=tempfile::tempdir().unwrap();
        let input=crate::timeline::TimelineAccountingInput {
            config:TimelineAccountingConfig {starting_equity:100.0,cost_rate:0.001,allow_short:true,..Default::default()},
            checkpoints:vec![
                TimelineCheckpointInput {date:"2024-01-02".into(),phase:"open".into(),returns:BTreeMap::from([("AAA".into(),0.0)]),
                    actions:vec![TimelineActionInput {action:"enter".into(),target_weights:BTreeMap::from([("AAA".into(),1.0)]),reason:None}]},
                TimelineCheckpointInput {date:"2024-01-02".into(),phase:"close".into(),returns:BTreeMap::from([("AAA".into(),0.1)]),actions:Vec::new()},
                TimelineCheckpointInput {date:"2024-01-03".into(),phase:"open".into(),returns:BTreeMap::from([("AAA".into(),-0.02),("LATE".into(),0.0)]),
                    actions:vec![TimelineActionInput {action:"set_target_weights".into(),target_weights:BTreeMap::from([("LATE".into(),-1.0)]),reason:None}]},
                TimelineCheckpointInput {date:"2024-01-03".into(),phase:"close".into(),returns:BTreeMap::from([("AAA".into(),0.01),("LATE".into(),0.03)]),actions:Vec::new()},
            ]};
        let old=crate::timeline::run_timeline_accounting(input.clone()).unwrap();
        let spooled=run_timeline_to_spool(input,&directory.path().join("spool"),
            &ReplayBudget {rows:1,serialized_bytes:65536,row_bytes:65536},&||false,&|_,_|{}).unwrap();
        let mut inline_writer=StreamingArtifactWriter::new(directory.path().join("inline").to_str().unwrap(),"parity",1).unwrap();
        inline_writer.append_candidate(0,"probe:single_backtest:fixed",&old,None).unwrap();
        let old_bundle=inline_writer.finish().unwrap();
        let mut writer=StreamingArtifactWriter::new(directory.path().join("streamed").to_str().unwrap(),"parity",1).unwrap();
        writer.append_spooled_candidate(0,"probe:single_backtest:fixed",&spooled,None,&||false,&|_,_|{}).unwrap();
        let bundle=writer.finish().unwrap();
        assert_eq!(bundle.bundle_paths.len(),11);
        for (name,path) in &bundle.bundle_paths {
            let actual=read_arrow_parquet(std::fs::File::open(path).unwrap()).unwrap();
            let expected=read_arrow_parquet(std::fs::File::open(&old_bundle.bundle_paths[name]).unwrap()).unwrap();
            assert!(actual.equals_missing(&expected),"{name}");
        }
        let manifest:Value=serde_json::from_slice(&std::fs::read(bundle.locator_path.unwrap()).unwrap()).unwrap();
        assert_eq!(manifest["candidates"][0]["candidate_id"],"probe:single_backtest:fixed");
        assert_eq!(manifest["candidates"][0]["tables"].as_object().unwrap().len(),11);
    }

    #[test]
    fn financial_scratch_has_a_separate_owner_and_disappears_on_cancel() {
        let directory=tempfile::tempdir().unwrap();
        let writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"owned_scratch_cancel",1).unwrap();
        let path=writer.candidate_spool_path(0).unwrap();
        assert!(!path.starts_with(&writer.stage_root),"financial scratch would accumulate as recovered artifacts");
        let root=path.parent().unwrap().to_path_buf();
        fs::create_dir(&path).unwrap();fs::write(path.join("events.jsonl"),vec![b'x';65536]).unwrap();
        drop(writer);
        assert!(!root.exists(),"canceled job leaked its exclusively owned scratch");
    }
    #[test]
    fn financial_scratch_is_released_before_successful_result_publication() {
        let directory=tempfile::tempdir().unwrap();
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"owned_scratch_publish",1).unwrap();
        let path=writer.candidate_spool_path(0).unwrap();let root=path.parent().unwrap().to_path_buf();
        assert!(!path.starts_with(&writer.stage_root));
        fs::create_dir(&path).unwrap();fs::write(path.join("events.jsonl"),b"scratch only").unwrap();
        writer.append_candidate(0,"probe",&minimal_streaming_summary(),None).unwrap();
        let bundle=writer.finish().unwrap();
        assert!(!root.exists(),"successful job retained its temporary finance copy");
        assert!(std::path::Path::new(bundle.locator_path.as_ref().unwrap()).is_file());
        assert_eq!(bundle.candidate_count,1);assert_eq!(bundle.bundle_paths.len(),11);
    }
    #[test]
    fn cancel_during_artifact_finalization_never_publishes_completed_candidate() {
        let directory=tempfile::tempdir().unwrap();
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"finalize_cancel",1).unwrap();
        writer.append_candidate(0,"probe",&minimal_streaming_summary(),None).unwrap();
        let target=writer.final_root.clone();
        let calls=std::cell::Cell::new(0);
        let result=writer.finish_with_control(&||{calls.set(calls.get()+1);calls.get()>=4});
        assert!(matches!(result,Err(SignalTimelineError::Canceled)),"finalization ignored cancellation");
        assert!(!target.exists(),"canceled finalization published a completed bundle");
    }

    #[test]
    fn bounded_shared_parts_preserve_candidate_rows_and_original_indices() {
        let directory=tempfile::tempdir().unwrap();
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"parts",2).unwrap();
        writer.max_part_rows=1;
        writer.append_candidate(0,"z",&minimal_streaming_summary(),None).unwrap();
        writer.append_candidate(1,"a",&minimal_streaming_summary(),None).unwrap();
        let bundle=writer.finish().unwrap();
        assert_eq!(bundle.bundle_parts.as_ref().unwrap()["equity_curve"].len(),2,"history was combined into an unbounded file");
        let locator:Value=serde_json::from_slice(&std::fs::read(bundle.locator_path.unwrap()).unwrap()).unwrap();
        let rows=locator["candidates"].as_array().unwrap();
        for row in rows {
            let id=row["candidate_id"].as_str().unwrap();
            assert_eq!(row["candidate_index"],if id=="z" {0} else {1});
            assert_eq!(row["tables"]["equity_curve"]["row_count"],1);
        }
        assert_ne!(rows[0]["tables"]["equity_curve"]["path"],rows[1]["tables"]["equity_curve"]["path"]);
    }

    #[test]
    fn canceled_candidate_cannot_publish_partial_bundle_even_if_finish_is_called() {
        let directory=tempfile::tempdir().unwrap();
        let mut summary=minimal_streaming_summary();
        summary.result_tables.equity_curve=vec![summary.result_tables.equity_curve[0].clone();8193];
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"canceled",1).unwrap();
        let canceled=std::cell::Cell::new(false);
        assert!(matches!(writer.append_candidate_with_control(0,"probe:single_backtest:fixed",&summary,None,
            &||canceled.get(),&|phase,_| {if phase=="artifact_rows_written" {canceled.set(true);}}),Err(SignalTimelineError::Canceled)));
        let final_root=writer.final_root.clone();
        assert!(writer.finish().is_err(),"canceled candidate was published as complete");
        assert!(!final_root.exists());
    }

    #[test]
    fn artifact_batches_flush_at_byte_budget_before_row_limit() {
        use crate::result_validator::SliceResultRows;
        let directory=tempfile::tempdir().unwrap();
        let summary=minimal_streaming_summary();
        let rows=vec![summary.result_tables.equity_curve[0].clone();16];
        let mut enriched=rows[0].clone();enriched.insert("Backtest_id".into(),Value::from("probe"));
        let row_bytes=serde_json::to_vec(&enriched).unwrap().len();
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"bytes",1).unwrap();
        writer.export_batch_bytes=2*row_bytes;
        let counts=RefCell::new(Vec::new());
        writer.append_candidate_sources(0,"probe",&[("equity_curve",&SliceResultRows(&rows))],None,&||false,
            &|phase,n| {if phase=="artifact_rows_written" {counts.borrow_mut().push(n);}}).unwrap();
        assert_eq!(counts.borrow().as_slice(),&[2,4,6,8,10,12,14,16],"serialized byte budget was ignored");
        writer.finish().unwrap();
    }

    #[test]
    fn oversized_artifact_row_poison_prevents_publication() {
        use crate::result_validator::SliceResultRows;
        let directory=tempfile::tempdir().unwrap();
        let rows=vec![BTreeMap::from([("Time".into(),Value::from("2024-01-01"))])];
        let mut writer=StreamingArtifactWriter::new(directory.path().to_str().unwrap(),"oversize",1).unwrap();
        writer.export_batch_bytes=4;
        assert!(writer.append_candidate_sources(0,"probe",&[("equity_curve",&SliceResultRows(&rows))],None,&||false,&|_,_|{}).is_err());
        let target=writer.final_root.clone();
        assert!(writer.finish().is_err());assert!(!target.exists());
    }

    #[test]
    fn failed_artifact_recovery_preserves_relative_path_content_and_each_version() {
        let directory=tempfile::tempdir().unwrap();
        let stage=directory.path().join("data/project/partial");
        fs::create_dir_all(&stage).unwrap();fs::write(stage.join("rows.jsonl"),b"first").unwrap();
        let first=recover_failed_artifact_stage(&stage,directory.path()).unwrap().unwrap();
        assert!(!stage.exists());assert!(first.ends_with("data/project/partial"));
        assert_eq!(fs::read(first.join("rows.jsonl")).unwrap(),b"first");
        fs::create_dir_all(&stage).unwrap();fs::write(stage.join("rows.jsonl"),b"second").unwrap();
        let second=recover_failed_artifact_stage(&stage,directory.path()).unwrap().unwrap();
        assert_ne!(first,second);assert_eq!(fs::read(first.join("rows.jsonl")).unwrap(),b"first");
        assert_eq!(fs::read(second.join("rows.jsonl")).unwrap(),b"second");
        assert!(recover_failed_artifact_stage(directory.path(),directory.path()).is_err());
        assert!(recover_failed_artifact_stage(&first,directory.path()).is_err());
        assert!(recover_failed_artifact_stage(&second,directory.path().join("missing").as_path()).is_err());
        assert_eq!(
            recover_failed_artifact_stage_if_root_exists(&second, directory.path().join("missing").as_path()).unwrap(),
            None
        );
        assert!(second.exists());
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
        for timeline in &summary.trusted_timelines {
            timeline.with_sources(|view|view.events.visit_events(&||false,&mut |event| {
                assert!(!event.actions.is_empty());Ok(())
            })).unwrap();
        }
    }

    #[test]
    fn sequential_signal_recipe_keeps_original_stable_sort_and_financial_result() {
        let input=SingleAssetNextOpenSignalInput {
            config:Default::default(),asset:"AAA".into(),
            dates:vec!["2024-01-03".into(),"2024-01-02".into(),"2024-01-03".into()],
            open:vec![100.0,110.0,120.0],close:vec![105.0,115.0,118.0],
            entry_signal:vec![true,false,false],exit_signal:vec![false,true,false],target_weight:1.0,
        };
        let returns=session_return_series(&input.open,&input.close).unwrap();
        // Independent original recipe before its stable financial sort.
        let mut checkpoints=Vec::new();
        for row in 0..input.dates.len() {
            let mut actions=Vec::new();
            if row>0 && input.entry_signal[row-1] {actions.push(TimelineActionInput {
                action:"enter".into(),target_weights:weights("AAA",1.0),reason:Some("entry +1 open".into()),
            });}
            if row>0 && input.exit_signal[row-1] {actions.push(TimelineActionInput {
                action:"exit".into(),target_weights:BTreeMap::new(),reason:Some("exit +1 open".into()),
            });}
            checkpoints.push(TimelineCheckpointInput {date:input.dates[row].clone(),phase:"open".into(),returns:asset_return("AAA",returns.overnight[row]),actions});
            checkpoints.push(TimelineCheckpointInput {date:input.dates[row].clone(),phase:"close".into(),returns:asset_return("AAA",returns.intraday[row]),actions:Vec::new()});
        }
        let expected=crate::timeline::run_timeline_accounting(crate::timeline::TimelineAccountingInput {config:input.config.clone(),checkpoints}).unwrap();
        let actual=run_single_asset_next_open_signal_timeline(input).unwrap();
        assert_eq!(serde_json::to_value(actual).unwrap(),serde_json::to_value(expected).unwrap());
    }

    #[test]
    fn deferred_trusted_sources_survive_publication_and_reject_changed_content() {
        let input=SingleAssetSignalBatchInput {
            config:TimelineAccountingConfig::default(),asset:"AAA".into(),
            dates:vec!["2024-01-02".into(),"2024-01-03".into(),"2024-01-04".into()],
            open:vec![100.0,110.0,120.0],close:vec![105.0,115.0,118.0],
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:vec![SingleAssetSignalCandidateInput {
                candidate_id:"deferred:single_backtest:fixed".into(),resolved_params:BTreeMap::new(),
                entry_signal:vec![true,false,false],exit_signal:vec![false,true,false],target_weight:1.0,
            }],
        };
        let baseline=run_single_asset_next_open_signal_batch(input.clone()).unwrap();
        let original=baseline.results[0].timeline.as_ref().unwrap();
        let output=tempfile::tempdir().unwrap();
        let mut managed=input;managed.artifact_output_dir=Some(output.path().to_string_lossy().to_string());
        let actual=run_single_asset_next_open_signal_batch(managed).unwrap();
        let mut expected=baseline.results.clone();expected[0].timeline=None;
        assert_eq!(serde_json::to_value(&actual.results).unwrap(),serde_json::to_value(expected).unwrap());
        let bundle=actual.artifact_bundle.as_ref().unwrap();assert_eq!(bundle.bundle_paths.len(),11);
        for (name,path) in &bundle.bundle_paths {
            let mut rows=candidate_table_rows(original,name).to_vec();
            for row in &mut rows {row.insert("Backtest_id".into(),Value::from(original_candidate_id(&baseline)));}
            crate::artifact_tables::validate_result_rows_parquet(std::path::Path::new(path),&rows,name).unwrap();
        }
        let trusted=actual.trusted_timelines[0].clone();
        let path=match &trusted {TrustedSignalTimeline::Staged(source)=>source.events.path.clone(),_=>panic!("managed source owner was not selected")};
        let holding=path.parent().unwrap().parent().unwrap().to_path_buf();
        assert!(!path.starts_with(output.path()));
        drop(actual);drop(output);
        trusted.with_sources(|view| {
            let mut events=Vec::new();view.events.visit_events(&||false,&mut |event| {events.push(event.clone());Ok(())}).unwrap();
            assert_eq!(serde_json::to_value(events).unwrap(),serde_json::to_value(&original.events).unwrap());
            for (source,expected) in [(view.rebalance_audit,&original.result_tables.rebalance_audit),(view.rebalance_trades,&original.result_tables.rebalance_trades)] {
                let mut rows=Vec::new();source.visit(&mut |row| {rows.push(row.clone());Ok(())}).unwrap();assert_eq!(&rows,expected);
            }
            let error=view.events.visit_events(&||true,&mut |_|panic!("canceled reader must not visit"));
            assert!(matches!(error,Err(TimelineAccountingError::Canceled)));
        });
        let clone=trusted.clone();drop(trusted);assert!(path.is_file());
        let before=fs::read_to_string(&path).unwrap();let changed=before.replacen("AAA","BBB",1);assert_ne!(before,changed);
        fs::write(&path,changed).unwrap();
        let error=clone.with_sources(|view|view.events.visit_events(&||false,&mut |_|Ok(()))).unwrap_err();
        assert!(error.to_string().contains("changed between reads"));
        drop(clone);assert!(!holding.exists(),"last temporary owner must release its holding directory");
    }

    fn original_candidate_id(summary:&SingleAssetSignalBatchSummary)->&str {&summary.results[0].candidate_id}

    #[test]
    fn managed_signal_observer_reads_complete_sources_and_exports_same_rows() {
        let input=SingleAssetSignalBatchInput {
            config:TimelineAccountingConfig::default(),asset:"AAA".into(),
            dates:vec!["2024-01-02".into(),"2024-01-03".into(),"2024-01-04".into()],
            open:vec![100.0,110.0,120.0],close:vec![105.0,115.0,118.0],
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:[true,false].into_iter().map(|active|SingleAssetSignalCandidateInput {
                candidate_id:format!("observer:parameter_matrix:{active}"),resolved_params:BTreeMap::new(),
                entry_signal:vec![active,false,false],exit_signal:vec![false,active,false],target_weight:1.0,
            }).collect(),
        };
        let baseline=run_single_asset_next_open_signal_batch(input.clone()).unwrap();
        let mut audits=Vec::new();
        let mut observer=|index:usize,id:&str,view:CandidateAuditView<'_>,_:&mut SingleAssetSignalCompactResult| {
            let original=baseline.results[index].timeline.as_ref().unwrap();
            let mut events=Vec::new();view.events.visit_events(&||false,&mut |event| {events.push(event.clone());Ok(())})?;
            assert_eq!(serde_json::to_value(events).unwrap(),serde_json::to_value(&original.events).unwrap());
            for (source,rows) in [(view.rebalance_audit,&original.result_tables.rebalance_audit),
                (view.rebalance_trades,&original.result_tables.rebalance_trades)] {
                let mut actual=Vec::new();source.visit(&mut |row| {actual.push(row.clone());Ok(())})
                    .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
                assert_eq!(&actual,rows);
            }
            assert_eq!(serde_json::to_value(&*view.validation).unwrap(),serde_json::to_value(&original.result_validation).unwrap());
            let audit=serde_json::json!({"mappings":[],"candidate":id});
            audits.push((id.to_owned(),audit.clone()));Ok(Some(audit))
        };
        let directory=tempfile::tempdir().unwrap();
        let mut managed=input.clone();managed.artifact_output_dir=Some(directory.path().to_string_lossy().to_string());
        let actual=run_single_asset_next_open_signal_batch_with_control_and_observer(managed,1,&||false,&|_|{},Some(&mut observer)).unwrap();
        assert!(actual.trusted_timelines.is_empty());
        let mut expected=baseline.results.clone();for result in &mut expected {result.timeline=None;}
        assert_eq!(serde_json::to_value(&actual.results).unwrap(),serde_json::to_value(expected).unwrap());
        let bundle=actual.artifact_bundle.unwrap();assert_eq!(bundle.bundle_paths.len(),12);
        for (name,path) in &bundle.bundle_paths {
            let rows=if name=="bar_time_audit" {combined_audit_rows(&audits)} else {
                let mut rows=Vec::new();
                for (id,_) in &audits {
                    let result=baseline.results.iter().find(|result|&result.candidate_id==id).unwrap();
                    for row in candidate_table_rows(result.timeline.as_ref().unwrap(),name) {
                        let mut row=row.clone();row.insert("Backtest_id".into(),Value::from(id.as_str()));rows.push(row);
                    }
                }rows
            };
            crate::artifact_tables::validate_result_rows_parquet(std::path::Path::new(path),&rows,name).unwrap();
        }
        let locator=std::path::PathBuf::from(bundle.locator_path.unwrap());
        assert_eq!(fs::read_dir(locator.parent().unwrap()).unwrap().count(),13);
        let cancel_dir=tempfile::tempdir().unwrap();
        let mut canceled_input=input;canceled_input.artifact_output_dir=Some(cancel_dir.path().to_string_lossy().to_string());
        let mut reject=|_:usize,_:&str,_:CandidateAuditView<'_>,_:&mut SingleAssetSignalCompactResult|Err(SignalTimelineError::Canceled);
        let completed=std::cell::Cell::new(0);
        let result=run_single_asset_next_open_signal_batch_with_control_and_observer(canceled_input,1,&||false,&|n|completed.set(n),Some(&mut reject));
        assert!(matches!(result,Err(SignalTimelineError::Canceled)));
        assert_eq!(completed.get(),0);assert_eq!(fs::read_dir(cancel_dir.path()).unwrap().count(),0);
    }

    #[test]
    fn position_checkpoint_recipes_match_preserved_complete_golden() {
        let mut config=TimelineAccountingConfig {allow_short:true,cost_rate:0.001,..Default::default()};
        config.simulated_account.allow_short_borrow=true;
        for reordered in [false,true] {
            for next_open in [false,true] {
                let input=SingleAssetPositionDecisionBatchInput {
                    config:config.clone(),asset:"AAA".into(),
                    dates:if reordered {vec!["2024-01-07","2024-01-02","2024-01-06","2024-01-03","2024-01-05","2024-01-04"]}
                        else {vec!["2024-01-02","2024-01-03","2024-01-04","2024-01-05","2024-01-06","2024-01-07"]}
                        .into_iter().map(str::to_owned).collect(),
                    open:vec![100.0,110.0,108.0,106.0,109.0,105.0],close:vec![105.0,107.0,110.0,108.0,106.0,107.0],
                    include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
                    candidates:[false,true].into_iter().map(|hold_same_direction|SingleAssetPositionDecisionCandidateInput {
                        candidate_id:format!("checkpoint:parameter_matrix:{hold_same_direction}"),resolved_params:BTreeMap::new(),
                        entry_signal:vec![true,true,true,true,true,true],position_weight_series:vec![1.0,1.0,f64::NAN,-1.0,-1.0,0.0],hold_same_direction,
                    }).collect(),
                };
                let summary=if next_open {run_single_asset_next_open_position_decision_batch(input)} else {run_single_asset_position_decision_batch(input)}.unwrap();
                assert_eq!(summary.results.len(),2);assert!(summary.results.iter().all(|result|result.timeline.as_ref().unwrap().checkpoints==12));
                if let Ok(root)=std::env::var("LO2CIN4BT_POSITION_RECIPE_BASELINE") {
                    let path=std::path::PathBuf::from(root).join(format!("position-{next_open}-{reordered}.json"));
                    let actual=serde_json::to_value(summary).unwrap();
                    if path.exists() {assert_eq!(actual,serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap());}
                    else {fs::write(path,serde_json::to_vec(&actual).unwrap()).unwrap();}
                }
            }
        }
    }

    #[test]
    fn managed_position_routes_preserve_complete_results() {
        let mut config=TimelineAccountingConfig {allow_short:true,..TimelineAccountingConfig::default()};
        config.simulated_account.allow_short_borrow=true;
        let input=SingleAssetPositionDecisionBatchInput {
            config,asset:"AAA".into(),
            dates:(2..=7).map(|day|format!("2024-01-{day:02}")).collect(),
            open:vec![100.0,110.0,108.0,106.0,109.0,105.0],
            close:vec![105.0,107.0,110.0,108.0,106.0,107.0],
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:[false,true].into_iter().map(|hold_same_direction|SingleAssetPositionDecisionCandidateInput {
                candidate_id:format!("position:parameter_matrix:{hold_same_direction}"),
                resolved_params:BTreeMap::from([("hold_same_direction".into(),hold_same_direction.to_string())]),
                entry_signal:vec![true,true,true,true,true,true],
                position_weight_series:vec![1.0,1.0,f64::NAN,-1.0,-1.0,0.0],hold_same_direction,
            }).collect(),
        };
        for route in 0..2 {
            let baseline=if route==0 {run_single_asset_position_decision_batch(input.clone())} else {
                run_single_asset_next_open_position_decision_batch(input.clone())
            }.unwrap();
            assert_eq!(baseline.trusted_timelines.len(),2);
            if let Ok(path)=std::env::var("LO2CIN4BT_POSITION_POLICY_BASELINE") {
                let path=std::path::PathBuf::from(path).join(format!("route-{route}.json"));
                let value=serde_json::to_value(&baseline).unwrap();
                if path.exists() {assert_eq!(value,serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap());}
                else {fs::write(path,serde_json::to_vec(&value).unwrap()).unwrap();}
            }
            let directory=tempfile::tempdir().unwrap();
            let mut managed=input.clone();managed.artifact_output_dir=Some(directory.path().to_string_lossy().to_string());
            let actual=if route==0 {run_single_asset_position_decision_batch(managed)} else {
                run_single_asset_next_open_position_decision_batch(managed)
            }.unwrap();
            assert!(actual.trusted_timelines.is_empty());
            let mut expected=baseline.results.clone();
            let timelines:Vec<_>=expected.iter_mut().map(|result|result.timeline.take().unwrap()).collect();
            assert_eq!(serde_json::to_value(&actual.results).unwrap(),serde_json::to_value(&expected).unwrap());
            let bundle=actual.artifact_bundle.unwrap();assert_eq!(bundle.bundle_paths.len(),11);
            for (name,path) in &bundle.bundle_paths {
                let mut expected_rows=Vec::new();
                for (result,timeline) in expected.iter().zip(&timelines) {
                    for row in candidate_table_rows(timeline,name) {
                        let mut row=row.clone();row.insert("Backtest_id".into(),Value::from(result.candidate_id.as_str()));
                        expected_rows.push(row);
                    }
                }
                crate::artifact_tables::validate_result_rows_parquet(std::path::Path::new(path),&expected_rows,name).unwrap();
            }
            let locator=std::path::PathBuf::from(bundle.locator_path.unwrap());
            assert_eq!(fs::read_dir(locator.parent().unwrap()).unwrap().count(),12);
        }
        let directory=tempfile::tempdir().unwrap();
        let mut managed=input;managed.artifact_output_dir=Some(directory.path().to_string_lossy().to_string());
        let canceled=std::cell::Cell::new(false);let completed=std::cell::Cell::new(0);
        let result=run_single_asset_next_open_position_decision_batch_with_control(managed,1,&||canceled.get(),&|n| {
            completed.set(n);canceled.set(true);
        });
        assert!(matches!(result,Err(SignalTimelineError::Canceled)));
        assert_eq!(completed.get(),1);
        assert_eq!(fs::read_dir(directory.path()).unwrap().count(),0);
    }

    #[test]
    fn preopen_entry_exit_uses_current_row_without_automatic_close() {
        let input = SingleAssetNextOpenSignalInput {
            config: TimelineAccountingConfig::default(), asset: "AAA".into(),
            dates: vec!["2024-01-02".into(), "2024-01-03".into(), "2024-01-04".into()],
            open: vec![100.0, 110.0, 120.0], close: vec![105.0, 115.0, 118.0],
            entry_signal: vec![true, false, false], exit_signal: vec![false, false, true],
            target_weight: 1.0,
        };
        let returns = std::sync::Arc::new(session_return_series(&input.open, &input.close).unwrap());
        let config = std::sync::Arc::new(input.config.clone());
        let output = crate::timeline::run_timeline_accounting_with_control(
            build_next_open_signal_input(input, returns, config, 0), &||false, &|_,_|{}
        ).unwrap();
        assert_eq!(output.events[0].actions[0].action, "enter");
        assert!(output.events[1].actions.is_empty());
        assert_eq!(output.events[3].active_positions, 1);
        assert_eq!(output.events[4].actions[0].action, "exit");
        assert_eq!(output.events[5].active_positions, 0);
    }

    #[test]
    fn preopen_position_persists_without_close_flatten_and_does_not_shift() {
        let input = SingleAssetPositionDecisionBatchInput {
            config: TimelineAccountingConfig::default(), asset: "AAA".into(),
            dates: vec!["2024-01-02".into(), "2024-01-03".into(), "2024-01-04".into()],
            open: vec![100.0, 110.0, 120.0], close: vec![105.0, 115.0, 118.0],
            include_full_results: true, artifact_output_dir: None, artifact_run_id: None,
            candidates: vec![SingleAssetPositionDecisionCandidateInput {
                candidate_id: "probe:single_backtest:preopen".into(), resolved_params: BTreeMap::new(),
                entry_signal: vec![true, false, true], position_weight_series: vec![1.0, f64::NAN, 0.0],
                hold_same_direction: true,
            }],
        };
        let summary = run_single_asset_preopen_position_decision_batch(input, false).unwrap();
        let events = &summary.results[0].timeline.as_ref().unwrap().events;
        assert_eq!(events[0].actions[0].target_weights["AAA"], 1.0);
        assert!(events[1].actions.is_empty());
        assert!(events[2].actions.is_empty());
        assert_eq!(events[3].active_positions, 1);
        assert!(events[4].actions[0].target_weights.is_empty());
        assert_eq!(events[5].active_positions, 0);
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
                hold_same_direction: false,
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
    fn cross_only_suppresses_repeated_target_across_missing_rows() {
        let mut config = TimelineAccountingConfig {
            allow_short: true,
            ..TimelineAccountingConfig::default()
        };
        config.simulated_account.allow_short_borrow = true;
        let input = SingleAssetPositionDecisionBatchInput {
            config,
            asset: "AAA".to_string(),
            dates: (1..=7).map(|day| format!("2024-01-{day:02}")).collect(),
            open: vec![100.0; 7],
            close: vec![100.0; 7],
            include_full_results: true,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: vec![SingleAssetPositionDecisionCandidateInput {
                candidate_id: "signal_probe:single_backtest:cross_only".to_string(),
                resolved_params: BTreeMap::new(),
                entry_signal: vec![true, true, false, true, true, true, false],
                position_weight_series: vec![1.0, 1.0, f64::NAN, 1.0, -1.0, -1.0, f64::NAN],
                hold_same_direction: true,
            }],
        };
        let summary = run_single_asset_next_open_position_decision_batch(input)
            .expect("cross-only position decision should run");
        let timeline = summary.results[0].timeline.as_ref().unwrap();
        let opens_with_actions = timeline.events.iter().filter(|event| event.phase == "open" && !event.actions.is_empty()).count();
        assert_eq!(opens_with_actions, 2);
        assert_eq!(timeline.events[2].actions[0].target_weights["AAA"], 1.0);
        assert_eq!(timeline.events[10].actions[0].target_weights["AAA"], -1.0);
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
                    hold_same_direction: false,
                },
                SingleAssetPositionDecisionCandidateInput {
                    candidate_id: "signal_probe:parameter_matrix:b".to_string(),
                    resolved_params: BTreeMap::new(),
                    entry_signal: vec![true, true],
                    position_weight_series: vec![1.0, 1.0],
                    hold_same_direction: false,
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
    fn result_release_reports_actual_bounded_disposal() {
        let mut summary = minimal_streaming_summary();
        let event = summary.events[0].clone();
        summary.events = vec![event; 16_385];
        let before = summary.final_equity;
        let expected = summary.events.len() + summary.daily_events.len()
            + summary.risk_gate_events.len() + summary.settlement_events.len()
            + ["equity_curve", "execution_equity_curve", "holdings", "rebalance_audit",
               "rebalance_trades", "risk_gate_events", "settlements", "asset_trade_ledger",
               "asset_fill_ledger", "asset_ledger_summary", "asset_pnl_ledger"]
                .iter().map(|key|candidate_table_rows(&summary,key).len()).sum::<usize>();
        let counts = RefCell::new(Vec::new());
        release_timeline_summary_with_progress(&mut summary, &|phase, n| {
            assert_eq!(phase, "result_release_rows"); counts.borrow_mut().push(n);
        });
        let counts=counts.borrow();
        assert_eq!(counts.last(), Some(&expected));
        assert!(counts.windows(2).all(|pair|pair[1]>pair[0] && pair[1]-pair[0]<=8_192));
        assert_eq!(counts[0],8_192);
        assert_eq!(summary.final_equity,before);
        assert!(summary.events.is_empty());
        assert!(summary.result_tables.execution_equity_curve.is_empty());
    }

    #[test]
    fn bounded_export_preserves_all_rows_and_late_extension_schema() {
                let directory=tempfile::tempdir().unwrap();
        let root=directory.path();
        let mut summary = minimal_streaming_summary();
        let row = summary.result_tables.equity_curve[0].clone();
        summary.result_tables.equity_curve = vec![row; 16_385];
        summary.result_tables.equity_curve[16_384].insert("Late_numeric".into(), Value::from(42.5));
        let mut expected = summary.result_tables.equity_curve.clone();
        for row in &mut expected { row.insert("Backtest_id".into(), Value::from("candidate")); }
        let counts = RefCell::new(Vec::new());
        let mut writer = StreamingArtifactWriter::new(root.to_str().unwrap(), "parity", 1).unwrap();
        writer.append_candidate_with_control(0, "candidate", &summary, None, &|| false,
            &|phase, count| { if phase == "artifact_rows_written" { counts.borrow_mut().push(count); } }).unwrap();
        let bundle = writer.finish().unwrap();
        let expected_path = root.join("expected.parquet");
        crate::artifact_tables::write_result_rows_parquet(&expected_path, &expected, "equity_curve").unwrap();
        let actual = read_arrow_parquet(std::fs::File::open(&bundle.bundle_paths["equity_curve"]).unwrap()).unwrap();
        let expected = read_arrow_parquet(std::fs::File::open(expected_path).unwrap()).unwrap();
        assert_eq!(actual.height(), 16_385);
        assert!(actual.equals_missing(&expected));
        assert_eq!(&counts.borrow()[..3], &[8_192, 16_384, 16_385]);
        let manifest: Value = serde_json::from_slice(&std::fs::read(bundle.locator_path.unwrap()).unwrap()).unwrap();
        assert_eq!(manifest["candidates"][0]["tables"]["equity_curve"]["row_count"], 16_385);
        assert!(bundle.bundle_paths.values().all(|path| std::path::Path::new(path).is_file()));
    }

    #[test]
    fn streamed_export_cancels_after_bounded_written_prefix() {
        let root = std::env::temp_dir().join(format!("bounded-export-{}", std::process::id()));
        let mut summary = minimal_streaming_summary();
        let row = summary.result_tables.equity_curve[0].clone();
        summary.result_tables.equity_curve = vec![row; 16_385];
        let written = std::cell::Cell::new(0usize);
        {
            let mut writer = StreamingArtifactWriter::new(root.to_str().unwrap(), "bounded", 1).unwrap();
            let result = writer.append_candidate_with_control(0, "candidate", &summary, None,
                &||written.get() >= 8_192,
                &|phase, count| { if phase == "artifact_rows_written" { written.set(count); } });
            assert!(matches!(result, Err(SignalTimelineError::Canceled)));
            assert_eq!(written.get(), 8_192);
            assert!(writer.candidate_tables.is_empty());
            assert!(!writer.final_root.exists());
        }
        assert!(!root.join("bounded_shared_parts").exists());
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
        assert!(!std::fs::read_dir(&output_dir).unwrap().any(|entry| entry
            .unwrap()
            .file_name()
            .to_string_lossy()
            .ends_with("_shared_parts")));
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

#[cfg(test)]
mod grouped_control_tests {
    use super::*;
    use std::cell::{Cell, RefCell};

    #[test]
    fn timer_recipes_preserve_phase_reentry_and_hold_golden() {
        for entry_phase in ["open","close"] {for restore_phase in ["open","close"] {
            for hold_bars in [0,1,3] {for entry_offset_bars in [0,1] {for reordered in [false,true] {
                let mut days=vec![2,3,4,5,6,7,8];if reordered {days=vec![8,2,7,3,6,4,5];}
                let input=ResetTimerBatchInput {
                    config:TimelineAccountingConfig {cost_rate:0.001,..Default::default()},assets:vec!["AAA".into(),"BBB".into()],
                    dates:days.into_iter().map(|day|format!("2024-01-{day:02}")).collect(),
                    open:BTreeMap::from([("AAA".into(),vec![100.0,110.0,108.0,106.0,109.0,105.0,107.0]),("BBB".into(),vec![100.0;7])]),
                    close:BTreeMap::from([("AAA".into(),vec![105.0,107.0,110.0,108.0,106.0,107.0,105.0]),("BBB".into(),vec![101.0;7])]),
                    baseline_weights:BTreeMap::from([("AAA".into(),0.2),("BBB".into(),0.3)]),
                    event_weights:BTreeMap::from([("AAA".into(),0.5),("BBB".into(),0.1)]),
                    restore_weights:BTreeMap::from([("AAA".into(),0.1),("BBB".into(),0.5)]),
                    entry_offset_bars,entry_phase:entry_phase.into(),restore_phase:restore_phase.into(),
                    include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
                    candidates:vec![ResetTimerCandidateInput {
                        candidate_id:"timerrecipe:single_backtest:fixed".into(),resolved_params:BTreeMap::new(),
                        entry_signal:vec![true,true,false,false,true,false,false],hold_bars,
                    }],
                };
                let actual=run_reset_timer_batch(input).unwrap();assert_eq!(actual.results[0].days,7);
                if let Ok(root)=std::env::var("LO2CIN4BT_CALENDAR_RECIPE_BASELINE") {
                    let path=std::path::PathBuf::from(root).join(format!("timer-{entry_phase}-{restore_phase}-{hold_bars}-{entry_offset_bars}-{reordered}.json"));
                    let value=serde_json::to_value(actual).unwrap();
                    if path.exists() {assert_eq!(value,serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap());}
                    else {fs::write(path,serde_json::to_vec(&value).unwrap()).unwrap();}
                }
            }}}
        }}
    }

    #[test]
    fn grouped_calendar_overlay_and_timer_callbacks_preserve_results_and_cancel() {
        let dates = vec!["2024-01-02".into(), "2024-01-03".into()];
        let config = TimelineAccountingConfig {starting_equity:100.0,cost_rate:0.001,..Default::default()};
        let calendar = CalendarSameSessionBatchInput {
            config:config.clone(),asset:"AAA".into(), dates:dates.clone(),
            open:vec![100.0,110.0],close:vec![105.0,107.0],
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:vec![CalendarSameSessionCandidateInput {
                candidate_id:"controlled:parameter_matrix:calendar".into(),resolved_params:BTreeMap::new(),
                ordinal:1,weekday:"Tuesday".into(),months:vec![1],target_weight:1.0,
            }],
        };
        let overlay = CalendarOverlayBatchInput {
            config:config.clone(), assets:vec!["AAA".into()],dates:dates.clone(),
            open:BTreeMap::from([("AAA".into(),vec![100.0,110.0])]),
            close:BTreeMap::from([("AAA".into(),vec![105.0,107.0])]),
            baseline_weights:BTreeMap::from([("AAA".into(),0.5)]),
            event_weights:BTreeMap::from([("AAA".into(),1.0)]),
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:calendar.candidates.clone(),
        };
        let timer = ResetTimerBatchInput {
            config,assets:vec!["AAA".into()],dates,
            open:overlay.open.clone(),close:overlay.close.clone(),
            baseline_weights:BTreeMap::new(),event_weights:overlay.event_weights.clone(),restore_weights:BTreeMap::new(),
            entry_offset_bars:1,entry_phase:"open".into(),restore_phase:"close".into(),
            include_full_results:true,artifact_output_dir:None,artifact_run_id:None,
            candidates:vec![ResetTimerCandidateInput {
                candidate_id:"controlled:parameter_matrix:timer".into(),resolved_params:BTreeMap::new(),
                entry_signal:vec![true,false],hold_bars:1,
            }],
        };
        let baselines = [run_single_asset_calendar_same_session_batch(calendar.clone()).unwrap(),
            run_calendar_overlay_batch(overlay.clone()).unwrap(),run_reset_timer_batch(timer.clone()).unwrap()];
        if let Ok(root)=std::env::var("LO2CIN4BT_CALENDAR_RECIPE_BASELINE") {
            for (route,baseline) in baselines.iter().enumerate() {
                let path=std::path::PathBuf::from(&root).join(format!("calendar-route-{route}.json"));
                let value=serde_json::to_value(baseline).unwrap();
                if path.exists() {assert_eq!(value,serde_json::from_slice::<Value>(&fs::read(path).unwrap()).unwrap());}
                else {fs::write(path,serde_json::to_vec(&value).unwrap()).unwrap();}
            }
        }
        for (route, baseline) in baselines.iter().enumerate() {
            let completed = RefCell::new(Vec::new());
            let work = RefCell::new(Vec::new());
            let actual = match route {
                0 => run_single_asset_calendar_same_session_batch_with_control(calendar.clone(),&||false,&|phase,rows|work.borrow_mut().push((phase.to_owned(),rows)),&|n|completed.borrow_mut().push(n)),
                1 => run_calendar_overlay_batch_with_control(overlay.clone(),&||false,&|phase,rows|work.borrow_mut().push((phase.to_owned(),rows)),&|n|completed.borrow_mut().push(n)),
                _ => run_reset_timer_batch_with_control(timer.clone(),&||false,&|phase,rows|work.borrow_mut().push((phase.to_owned(),rows)),&|n|completed.borrow_mut().push(n)),
            }.unwrap();
            assert_eq!(serde_json::to_value(actual).unwrap(),serde_json::to_value(baseline).unwrap());
            assert_eq!(*completed.borrow(),vec![1]);
            assert!(work.borrow().iter().any(|(phase,rows)|phase=="checkpoint_execution" && *rows==4));
            let cancel = Cell::new(false);
            let financial_completed = Cell::new(0);
            let on_work = |phase:&str,_:usize| {if phase=="checkpoint_execution" {cancel.set(true);}};
            let on_complete = |n| financial_completed.set(n);
            let result = match route {
                0 => run_single_asset_calendar_same_session_batch_with_control(calendar.clone(),&||cancel.get(),&on_work,&on_complete),
                1 => run_calendar_overlay_batch_with_control(overlay.clone(),&||cancel.get(),&on_work,&on_complete),
                _ => run_reset_timer_batch_with_control(timer.clone(),&||cancel.get(),&on_work,&on_complete),
            };
            assert!(matches!(result,Err(SignalTimelineError::Accounting(TimelineAccountingError::Canceled))));
            assert_eq!(financial_completed.get(),0);
        }
        // These are the real managed batch entrypoints, using their existing
        // strategy builders, not a direct spool-only test adapter.
        for (route, baseline) in baselines.iter().enumerate() {
            let directory=tempfile::tempdir().unwrap();
            let output=directory.path().to_string_lossy().to_string();
            let mut managed_calendar=calendar.clone();managed_calendar.artifact_output_dir=Some(output.clone());
            let mut managed_overlay=overlay.clone();managed_overlay.artifact_output_dir=Some(output.clone());
            let mut managed_timer=timer.clone();managed_timer.artifact_output_dir=Some(output);
            let actual=match route {
                0=>run_single_asset_calendar_same_session_batch(managed_calendar).unwrap(),
                1=>run_calendar_overlay_batch(managed_overlay).unwrap(),
                _=>run_reset_timer_batch(managed_timer).unwrap(),
            };
            let mut expected=baseline.results.clone();
            let original=expected[0].timeline.take().unwrap();
            assert_eq!(serde_json::to_value(&actual.results).unwrap(),serde_json::to_value(&expected).unwrap());
            let bundle=actual.artifact_bundle.unwrap();
            assert_eq!(bundle.bundle_paths.len(),11);
            for (name,path) in &bundle.bundle_paths {
                let mut rows=candidate_table_rows(&original,name).to_vec();
                for row in &mut rows {row.insert("Backtest_id".into(),Value::from(expected[0].candidate_id.as_str()));}
                crate::artifact_tables::validate_result_rows_parquet(std::path::Path::new(path),&rows,name).unwrap();
            }
            let locator=std::path::PathBuf::from(bundle.locator_path.unwrap());
            assert_eq!(fs::read_dir(locator.parent().unwrap()).unwrap().count(),12,"internal spool must not appear in published artifacts");
            let cancel_directory=tempfile::tempdir().unwrap();
            let output=Some(cancel_directory.path().to_string_lossy().to_string());
            let mut calendar=calendar.clone();calendar.artifact_output_dir=output.clone();
            let mut overlay=overlay.clone();overlay.artifact_output_dir=output.clone();
            let mut timer=timer.clone();timer.artifact_output_dir=output;
            let canceled=Cell::new(false);let completed=Cell::new(0);
            let progress=|phase:&str,_:usize| {if phase=="artifact_rows_written" {canceled.set(true);}};
            let result=match route {
                0=>run_single_asset_calendar_same_session_batch_with_control(calendar,&||canceled.get(),&progress,&|n|completed.set(n)),
                1=>run_calendar_overlay_batch_with_control(overlay,&||canceled.get(),&progress,&|n|completed.set(n)),
                _=>run_reset_timer_batch_with_control(timer,&||canceled.get(),&progress,&|n|completed.set(n)),
            };
            assert!(matches!(result,Err(SignalTimelineError::Canceled)));
            assert_eq!(completed.get(),0);
            assert_eq!(fs::read_dir(cancel_directory.path()).unwrap().count(),0);
        }
    }

    #[test]
    fn lazy_reset_provider_stops_before_generating_unused_candidates() {
        use std::cell::Cell;
        let generated = Cell::new(0usize);
        let cancel = Cell::new(false);
        let input = ResetTimerBatchInput {
            config: TimelineAccountingConfig::default(),
            assets: vec!["AAA".into()],
            dates: vec!["2024-01-02".into(), "2024-01-03".into()],
            open: BTreeMap::from([("AAA".into(), vec![100.0, 101.0])]),
            close: BTreeMap::from([("AAA".into(), vec![100.0, 102.0])]),
            baseline_weights: BTreeMap::from([("AAA".into(), 0.0)]),
            event_weights: BTreeMap::from([("AAA".into(), 1.0)]),
            restore_weights: BTreeMap::from([("AAA".into(), 0.0)]),
            entry_offset_bars: 1,
            entry_phase: "open".into(),
            restore_phase: "close".into(),
            include_full_results: false,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: Vec::new(),
        };
        let candidates = (0..620).map(|index| {
            generated.set(generated.get() + 1);
            Ok(ResetTimerCandidateInput {
                candidate_id: format!("lazy_reset:parameter_matrix:{index}"),
                resolved_params: BTreeMap::new(),
                entry_signal: vec![true, false],
                hold_bars: 1,
            })
        });
        let result = run_reset_timer_batch_with_candidates(
            input, 620, candidates, &|| cancel.get(), &|_, _| {}, &|count| {
                assert_eq!(count, 1);
                cancel.set(true);
            },
        );
        assert!(matches!(result, Err(SignalTimelineError::Canceled)));
        assert_eq!(generated.get(), 1, "canceled candidates were materialized");
    }


    #[test]
    fn lazy_reset_candidates_match_eager_full_financial_results() {
        let candidates = (1..=3).map(|hold| ResetTimerCandidateInput {
            candidate_id: format!("lazy_reset:parameter_matrix:{hold}"),
            resolved_params: BTreeMap::from([("hold".into(), hold.to_string())]),
            entry_signal: if hold == 3 { vec![false; 5] }
                else { vec![true, true, false, true, false] },
            hold_bars: hold,
        }).collect::<Vec<_>>();
        let input = ResetTimerBatchInput {
            config: TimelineAccountingConfig {
                cost_rate: 0.0015,
                ..TimelineAccountingConfig::default()
            },
            assets: vec!["AAA".into(), "BBB".into()],
            dates: (2..=6).map(|day| format!("2024-01-{day:02}")).collect(),
            open: BTreeMap::from([
                ("AAA".into(), vec![100.0, 101.0, 98.0, 99.0, 103.0]),
                ("BBB".into(), vec![50.0, 49.0, 52.0, 51.0, 53.0]),
            ]),
            close: BTreeMap::from([
                ("AAA".into(), vec![100.0, 102.0, 97.0, 101.0, 104.0]),
                ("BBB".into(), vec![50.0, 48.0, 53.0, 50.0, 54.0]),
            ]),
            baseline_weights: BTreeMap::from([("AAA".into(), 0.0), ("BBB".into(), 0.0)]),
            event_weights: BTreeMap::from([("AAA".into(), 0.6), ("BBB".into(), 0.4)]),
            restore_weights: BTreeMap::from([("AAA".into(), 0.0), ("BBB".into(), 0.0)]),
            entry_offset_bars: 1,
            entry_phase: "open".into(),
            restore_phase: "close".into(),
            include_full_results: true,
            artifact_output_dir: None,
            artifact_run_id: None,
            candidates: candidates.clone(),
        };
        let eager = run_reset_timer_batch(input.clone()).unwrap();
        assert!(!eager.results[0].timeline.as_ref().unwrap().result_tables.asset_fill_ledger.is_empty());
        assert!(eager.results[2].timeline.as_ref().unwrap().result_tables.asset_fill_ledger.is_empty());
        let mut lazy_input = input;
        lazy_input.candidates.clear();
        let lazy = run_reset_timer_batch_with_candidates(
            lazy_input, 3, candidates.into_iter().map(Ok), &|| false, &|_, _| {}, &|_| {},
        ).unwrap();
        assert_eq!(serde_json::to_value(lazy).unwrap(), serde_json::to_value(eager).unwrap());
    }

}

// Financial scratch is engine-created and never a user artifact. Keep its
// exclusive owner outside Company so successful candidates do not accumulate
// multi-gigabyte recoverable copies. Published and failed result stages retain
// their original Company recovery policy.
fn create_external_financial_scratch()->Result<tempfile::TempDir,SignalTimelineError> {
    let base=std::env::temp_dir().canonicalize().map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
    match std::path::Path::new("C:/Company").canonicalize() {
        Ok(company) if base.starts_with(&company)=>return Err(SignalTimelineError::ArtifactExport("financial scratch requires a non-Company temporary root".into())),
        Ok(_)=>{},
        Err(error) if error.kind()==std::io::ErrorKind::NotFound=>{},
        Err(error)=>return Err(SignalTimelineError::ArtifactExport(error.to_string())),
    }
    tempfile::Builder::new().prefix("lo2cin4bt-financial-").tempdir_in(base)
        .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))
}

fn cleanup_financial_spool(path:&std::path::Path)->Result<(),SignalTimelineError> {
    if !path.exists() {return Ok(());}
    match recover_failed_artifact_stage_if_root_exists(path,std::path::Path::new("C:/Company")) {
        Ok(Some(_))=>Ok(()),
        Ok(None)=>fs::remove_dir_all(path).map_err(|error|SignalTimelineError::ArtifactExport(error.to_string())),
        Err(error)=>Err(SignalTimelineError::ArtifactExport(error)),
    }
}
