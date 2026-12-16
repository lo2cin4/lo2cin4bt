//! Descriptor-only service boundary for saved strategy composition.
//! No browser arrays, market downloads, or strategy execution enter here.
mod benchmark;
pub(crate) mod benchmark_import;
mod cash;
pub(crate) mod desktop;
pub use desktop::periodic::run_periodic_files;
mod perpetual;
mod io;
mod publish;
pub mod projection;
mod saved;
mod source;
pub(crate) mod table_view;

use crate::composition::{CompositionConfig, SourceIdentity};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const CONTRACT: &str = "strategy_composition_files.v1";
pub const ANALYSIS_CONTRACT: &str = "strategy_composition_analysis_files.v2";
// Bound the additional 3 x 32 x 32 nullable coefficients and their summary.
const MANIFEST_LIMIT: u64 = (128 + 80) * 1024;
const ANALYSIS_MANIFEST_LIMIT: u64 = (256 + 80) * 1024;
type Row = BTreeMap<String, serde_json::Value>;
type Rows = Vec<Row>;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRef {
    pub relative_path: String,
    pub content_hash: String,
    pub size_bytes: u64,
    pub row_count: usize,
    /// Exact selected candidate rows; market/session tables use the full count.
    pub selected_rows: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SavedSource {
    pub identity: SourceIdentity,
    pub weight_bps: u32,
    /// Verified control-plane snapshot, not guessed from a ticker suffix.
    pub valuation_currency: String,
    pub period_seconds: u32,
    pub calendar_id: String,
    pub execution_stream_id: String,
    pub symbols: Vec<String>,
    pub daily: bool,
    pub tables: BTreeMap<String, FileRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash: Option<CashSourceMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub perpetual: Option<PerpetualSourceMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PerpetualSourceMetadata { pub request_hash:String, pub source_content_hash:String }

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashSourceMetadata {
    pub request_id: String,
    pub request_hash: String,
    pub source_content_hash: String,
    pub money_scale: u32,
    pub opening_cash_atoms: String,
    pub final_nav_atoms: String,
    pub tax_policy: String,
    pub trade_summary: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub single_spec: Option<CashSingleSpec>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CashSingleSpec {
    pub money_scale: u32, pub price_scale: u32, pub quantity_scale: u32,
    pub money_increment: i64, pub price_increment: i64, pub quantity_increment: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CompositionFileRequest {
    pub schema_version: String,
    pub app_root: PathBuf,
    pub run_id: String,
    pub config: CompositionConfig,
    pub sources: Vec<SavedSource>,
}

pub fn run_composition_files(
    request: CompositionFileRequest,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(serde_json::Value),
) -> Result<serde_json::Value, String> {
    if serde_json::to_vec(&request)
        .map_err(|e| e.to_string())?
        .len()
        > 128 * 1024
    {
        return Err("composition request exceeds metadata budget".into());
    }
    if request.schema_version != CONTRACT
        || request.sources.is_empty()
        || request.sources.len() > crate::composition::MAX_SOURCES
        || !io::safe_id(&request.run_id)
    {
        return Err("invalid composition file request".into());
    }
    crate::composition::validate_controls(
        &request.config,
        &request
            .sources
            .iter()
            .map(|s| s.weight_bps)
            .collect::<Vec<_>>(),
    )
    .map_err(|e| e.to_string())?;
    let root = request.app_root.canonicalize().map_err(|e| e.to_string())?;
    if root.parent().is_none() {
        return Err("app root is too broad".into());
    }
    let mut sources = Vec::new();
    let mut budget = io::ReadBudget::default();
    let mut proofs = BTreeMap::new();
    for (index, descriptor) in request.sources.iter().enumerate() {
        if descriptor.identity.run_id == request.run_id || !io::safe_id(&descriptor.identity.run_id)
        {
            return Err("invalid or self-referencing source run".into());
        }
        if cancelled() {
            return Err("composition cancelled".into());
        }
        progress(
            serde_json::json!({"step":"composition_source", "completed":index,
            "total":request.sources.len(), "message":"Verifying saved composition source"}),
        );
        sources.push(source::load(&root, descriptor, &mut budget, cancelled)?);
        for reference in descriptor.tables.values() {
            if let Some(old) = proofs.insert(
                reference.relative_path.clone(),
                reference.content_hash.clone(),
            ) {
                if old != reference.content_hash {
                    return Err("conflicting source file hashes".into());
                }
            }
        }
    }
    let output = crate::composition::compose(
        crate::composition::CompositionInput {
            config: request.config.clone(),
            sources,
        },
        cancelled,
        &|step, completed, total| {
            progress(serde_json::json!({"step":step,
            "completed":completed, "total":total, "message":"Computing strategy composition"}))
        },
    )
    .map_err(|e| e.to_string())?;
    if cancelled() {
        return Err("composition cancelled".into());
    }
    progress(
        serde_json::json!({"step":"composition_save", "message":"Saving complete composition tables"}),
    );
    publish::save(&root, &request, &output, proofs, cancelled)
}

pub use saved::AnalysisFileRequest;

fn run_saved_analysis_files(
    request: AnalysisFileRequest,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(serde_json::Value),
) -> Result<serde_json::Value, String> {
    if serde_json::to_vec(&request)
        .map_err(|e| e.to_string())?
        .len()
        > 128 * 1024
        || request.schema_version != ANALYSIS_CONTRACT
    {
        return Err("invalid or oversized composition analysis request".into());
    }
    let root = request.app_root.canonicalize().map_err(|e| e.to_string())?;
    if root.parent().is_none() {
        return Err("app root is too broad".into());
    }
    progress(
        serde_json::json!({"step":"composition_analysis_read","message":"Verifying saved composition evidence"}),
    );
    let loaded = saved::load(&root, &request, cancelled)?;
    progress(
        serde_json::json!({"step":"composition_analysis_compute","message":"Computing saved composition window"}),
    );
    let output = crate::composition::analyze_saved(
        loaded.input,
        loaded.period,
        loaded.times,
        loaded.indices,
        loaded.rows,
        request.requested_window,
        request.calculation.clone(),
        loaded.initial_saved_equity,
        loaded.monetary_scale,
        loaded.excluded_first_row_rebalance_fee,
        cancelled,
    )
    .map_err(|e| e.to_string())?;
    if cancelled() {
        return Err("composition cancelled".into());
    }
    progress(
        serde_json::json!({"step":"composition_analysis_save","message":"Saving immutable composition analysis"}),
    );
    publish::save_analysis(&root, &request, &output, cancelled)
}

#[cfg(test)]
mod tests;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReconfigureFileRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<benchmark::BenchmarkDescriptor>,
    pub schema_version: String,
    pub execution_mode: String,
    pub app_root: PathBuf,
    pub run_id: String,
    pub requested_window: crate::composition::AnalysisWindow,
    pub calculation: crate::composition::AnalysisCalculation,
    pub config: CompositionConfig,
    pub sources: Vec<SavedSource>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(untagged)]
#[expect(clippy::large_enum_variant, reason = "Keep the public variant payload type and its construction contract stable")]
pub enum CompositionAnalysisRequest {
    Analyze(AnalysisFileRequest),
    Reconfigure(ReconfigureFileRequest),
}

pub fn run_composition_analysis_files(
    request: CompositionAnalysisRequest,
    cancelled: &dyn Fn() -> bool,
    progress: &dyn Fn(serde_json::Value),
) -> Result<serde_json::Value, String> {
    match request {
        CompositionAnalysisRequest::Analyze(request) => {
            run_saved_analysis_files(request, cancelled, progress)
        }
        CompositionAnalysisRequest::Reconfigure(request) => {
            if request.schema_version != ANALYSIS_CONTRACT
                || request.execution_mode != "reconfigure_new"
                || !io::safe_id(&request.run_id)
                || serde_json::to_vec(&request)
                    .map_err(|e| e.to_string())?
                    .len()
                    > 128 * 1024
            {
                return Err("invalid reconfiguration request".into());
            }
            request.calculation.validate().map_err(|e| e.to_string())?;
            crate::composition::validate_controls(
                &request.config,
                &request
                    .sources
                    .iter()
                    .map(|s| s.weight_bps)
                    .collect::<Vec<_>>(),
            )
            .map_err(|e| e.to_string())?;
            let root = request.app_root.canonicalize().map_err(|e| e.to_string())?;
            if root.parent().is_none() {
                return Err("app root is too broad".into());
            }
            let mut budget = io::ReadBudget::default();
            let mut sources = Vec::new();
            let mut proofs = BTreeMap::new();
            for descriptor in &request.sources {
                if descriptor.identity.run_id == request.run_id
                    || !io::safe_id(&descriptor.identity.run_id)
                {
                    return Err("invalid reconfiguration source identity".into());
                }
                sources.push(source::load(&root, descriptor, &mut budget, cancelled)?);
                for reference in descriptor.tables.values() {
                    if let Some(previous) = proofs.insert(
                        reference.relative_path.clone(),
                        reference.content_hash.clone(),
                    ) {
                        if previous != reference.content_hash {
                            return Err("conflicting source hashes".into());
                        }
                    }
                }
            }
            let output = crate::composition::reconfigure(
                crate::composition::CompositionInput {
                    config: request.config.clone(),
                    sources,
                },
                request.requested_window,
                request.calculation.clone(),
                cancelled,
                &|step, completed, total| {
                    progress(serde_json::json!({"step":step,"completed":completed,"total":total}))
                },
            )
            .map_err(|e| e.to_string())?;
            publish::save_reconfigured(&root, &request, &output, proofs, cancelled)
        }
    }
}
