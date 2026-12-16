//! Standalone, descriptor-only comparison of committed native candidates.
//! This publishes no app result and retains no app dependencies.
use super::{dependency_connection, error, io, safe_path, sources, METADATA};
use crate::composition::{
    periodic::{compare, PeriodicConfig},
    CompositionError, MAX_SOURCES,
};
use crate::composition_files::source;
use rusqlite::TransactionBehavior;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    fs::File,
    io::{BufWriter, Read, Write},
    path::Path,
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Selection {
    run_id: String,
    candidate_id: String,
    weight_bps: u32,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    run_id: String,
    config: PeriodicConfig,
    sources: Vec<Selection>,
}

/// Resolve the exact committed identities using the same validator, ledgers,
/// market clock and per-request read budget as managed composition. Write a
/// self-contained receipt to a new caller-owned file, never a transport array.
pub fn run_periodic_files(
    repo: &Path,
    request: &Path,
    output: &Path,
    cancelled: &dyn Fn() -> bool,
) -> Result<Value, String> {
    let mut bytes = Vec::new();
    File::open(request)
        .map_err(error)?
        .take(METADATA + 1)
        .read_to_end(&mut bytes)
        .map_err(error)?;
    if bytes.len() > METADATA as usize {
        return Err("periodic comparison request exceeds metadata budget".into());
    }
    let request: Request = serde_json::from_slice(&bytes).map_err(error)?;
    if !io::safe_id(&request.run_id) || !(2..=MAX_SOURCES).contains(&request.sources.len()) {
        return Err("invalid comparison run_id or missing strategy/security leg".into());
    }
    let outputs = repo.canonicalize().map_err(error)?.join("outputs");
    let root = outputs.join("app");
    safe_path(&outputs)?;
    safe_path(&root)?;
    let mut budget = io::ReadBudget::default();
    let mut loaded = Vec::new();
    let mut symbols = Vec::new();
    // Hold the deletion guard while taking the complete in-memory snapshot.
    // There is no dependent registry entry or publication to pin afterwards.
    let mut db = dependency_connection(&root)?;
    let guard = db
        .transaction_with_behavior(TransactionBehavior::Immediate)
        .map_err(error)?;
    for leg in &request.sources {
        if cancelled() {
            return Err("composition cancelled".into());
        }
        let id = format!("{} / {}", leg.run_id, leg.candidate_id);
        let (saved, _) = sources::resolve(
            &root,
            &leg.run_id,
            &leg.candidate_id,
            leg.weight_bps,
            cancelled,
        )
        .map_err(|e| format!("cannot resolve leg {id}: {}", e.message))?;
        let names = saved.symbols.join(",");
        if !saved.daily || saved.calendar_id != request.config.calendar_id.as_str() {
            return Err(format!(
                "leg {id} ({names}) requires daily closes on {}",
                request.config.calendar_id.as_str()
            ));
        }
        let source = source::load(&root, &saved, &mut budget, cancelled)
            .map_err(|e| format!("leg {id} ({names}): {e}"))?;
        symbols.push((id, names));
        loaded.push(source);
    }
    guard.commit().map_err(error)?;

    let receipt = compare(&request.run_id, &request.config, &loaded, cancelled).map_err(|e| {
        if let CompositionError::Source { source_id, .. } = &e {
            if let Some((_, names)) = symbols.iter().find(|(key, _)| key == source_id) {
                return format!("{e} (symbols {names})");
            }
        }
        e.to_string()
    })?;
    let parent = output
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut stage = tempfile::NamedTempFile::new_in(parent).map_err(error)?;
    {
        let mut writer = BufWriter::new(stage.as_file_mut());
        serde_json::to_writer(&mut writer, &receipt).map_err(error)?;
        writer.flush().map_err(error)?;
    }
    stage.as_file().sync_all().map_err(error)?;
    if cancelled() {
        return Err("composition cancelled".into());
    }
    stage.persist_noclobber(output).map_err(error)?;
    Ok(json!({
        "run_id": receipt.report.run_id,
        "receipt_sha256": receipt.receipt_sha256,
        "session_count": receipt.report.sessions.len(),
        "summary": receipt.report.summary,
    }))
}
