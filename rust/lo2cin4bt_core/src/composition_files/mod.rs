//! Descriptor-only service boundary for saved strategy composition.
//! No browser arrays, market downloads, or strategy execution enter here.
mod io;
mod publish;
mod source;

use crate::composition::{CompositionConfig, SourceIdentity};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::PathBuf;

pub const CONTRACT: &str = "strategy_composition_files.v1";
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

#[cfg(test)]
mod tests;
