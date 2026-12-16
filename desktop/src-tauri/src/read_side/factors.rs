//! Workspace discovery is metadata only. The engine reopens and validates
//! complete factor tables before fitting. Only a completed study has an index.
use super::{file_generation, filesystem, native_response, read, relative_path, safe_directory};
use crate::{
    gateway::{self, GatewayResponse},
    strategy_sources::digest,
};
use bytes::Bytes;
use hyper::StatusCode;
use serde_json::{json, Value};
use std::{
    fs,
    path::{Path, PathBuf},
};

pub(crate) const OUTPUT: &str = "workspace/outputs/factor-research";
const STUDIES: &str = "/api/factor-research/studies/";

pub(crate) fn presets() -> Value {
    json!([
        {"id":"btc","symbols":["BTC"],"calendar":"CRYPTO_24_7"},
        {"id":"etfs","symbols":["QQQ","SPY","TLT","GLD"],"calendar":"XNYS"}
    ])
}

pub(crate) fn valid_id(id: &str) -> bool {
    id.len() == 32
        && id
            .bytes()
            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
}

// Reject device names, streams, traversal and redirected ancestors, including
// Windows junctions. A new vault may have missing trailing directories.
pub(crate) fn workspace_path(root: &Path, raw: &str) -> Option<PathBuf> {
    let name = raw.replace('\\', "/");
    if !name.starts_with("workspace/") || !relative_path(&name) {
        return None;
    }
    let mut path = root.to_owned();
    for part in name.split('/') {
        path.push(part);
        match path.symlink_metadata() {
            Ok(_) => safe_directory(&path)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(_) => return None,
        }
    }
    Some(path)
}

fn metadata(dir: &Path, name: &str) -> Option<Value> {
    let path = dir.join(name);
    serde_json::from_slice(&read(dir, &path, file_generation(&path)??)?).ok()
}

fn is_hash(v: &Value) -> bool {
    v.as_str()
        .is_some_and(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn sealed(dir: &Path, signal: bool) -> Option<Value> {
    let (name, schema, prefix) = if signal {
        ("signal_manifest.json", "alpha_signal.v1", "signal")
    } else {
        ("factor_manifest.json", "factor_table.v1", "part")
    };
    let m = metadata(dir, name)?;
    if m["schema_version"] != schema
        || !is_hash(&m["content_hash"])
        || m["row_count"].as_u64()? == 0
    {
        return None;
    }
    if signal {
        m["signal_id"].as_str()?;
        m["model_kind"].as_str()?;
        m["factor_hashes"].as_object()?;
    } else {
        m["factor_id"].as_str()?;
        m["clock"].as_str()?;
        m["tail_partitions"].as_array()?;
        if m["future_perturbation_verified"] != true {
            return None;
        }
    }
    for part in std::iter::once(&m).chain(m["tail_partitions"].as_array().into_iter().flatten()) {
        let sha = part["parquet_sha256"].as_str()?;
        if !is_hash(&part["parquet_sha256"])
            || part["parquet_relative_path"] != format!("{prefix}-{sha}.parquet")
        {
            return None;
        }
        let path = dir.join(part["parquet_relative_path"].as_str()?);
        if filesystem::hash(dir, &path, file_generation(&path)??)? != format!("sha256:{sha}") {
            return None;
        }
    }
    Some(m)
}

fn index(dir: &Path, id: &str) -> Option<Value> {
    let i = metadata(dir, "index.json")?;
    if !valid_id(id) || i["study_id"] != id || !is_hash(&i["study_sha256"]) {
        return None;
    }
    file_generation(&dir.join("study.json"))??;
    Some(i)
}

fn overview(root: &Path) -> Value {
    let mut factors = Vec::new();
    let mut signals = Vec::new();
    let mut studies = Vec::new();
    let mut pending = vec![(root.join("workspace"), None::<Value>)];
    while let Some((dir, owner)) = pending.pop() {
        if safe_directory(&dir).is_none() {
            continue;
        }
        let Ok(relative) = dir.strip_prefix(root) else {
            continue;
        };
        let Some(path) = relative.to_str().map(|s| s.replace('\\', "/")) else {
            continue;
        };
        let mut owner = owner;
        if dir.parent() == Some(root.join(OUTPUT).as_path()) {
            owner = index(&dir, dir.file_name().and_then(|s| s.to_str()).unwrap_or(""));
            if owner.is_none() {
                continue;
            }
        }
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let Ok(ty) = entry.file_type() else { continue };
            let name = entry.file_name();
            if ty.is_dir() {
                pending.push((entry.path(), owner.clone().filter(|_| name == "signal")));
            } else if name == "factor_manifest.json" {
                if let Some(m) = sealed(&dir, false) {
                    factors.push(json!({"path":path,"factor_id":m["factor_id"],"clock":m["clock"],"row_count":m["row_count"],"content_hash":m["content_hash"]}));
                }
            } else if name == "signal_manifest.json" {
                if let Some(m) = sealed(&dir, true) {
                    if let Some(i) = &owner {
                        if i["content_hash"] != m["content_hash"] {
                            continue;
                        }
                        studies.push(json!({"study_id":i["study_id"],"created_at":i["created_at"],"preset":i["preset"],"signal_id":m["signal_id"],"model_kind":m["model_kind"]}));
                    }
                    signals.push(json!({"path":path,"study_id":owner.as_ref().map(|i|&i["study_id"]),"signal_id":m["signal_id"],"model_kind":m["model_kind"],"row_count":m["row_count"],"content_hash":m["content_hash"]}));
                }
            }
        }
    }
    for rows in [&mut factors, &mut signals] {
        rows.sort_by(|a, b| a["path"].as_str().cmp(&b["path"].as_str()));
    }
    studies.sort_by(|a, b| b["created_at"].as_str().cmp(&a["created_at"].as_str()));
    json!({"presets":presets(),"factors":factors,"signals":signals,"studies":studies})
}

fn study(root: &Path, id: &str) -> Option<Vec<u8>> {
    if !valid_id(id) {
        return None;
    }
    let dir = workspace_path(root, &format!("{OUTPUT}/{id}"))?;
    let record = index(&dir, id)?;
    let signal = dir.join("signal");
    safe_directory(&signal)?;
    let manifest = sealed(&signal, true)?;
    let path = dir.join("study.json");
    let bytes = read(&dir, &path, file_generation(&path)??)?;
    if record["study_sha256"] != digest(&bytes)
        || record["content_hash"] != manifest["content_hash"]
        || record["manifest_sha256"] != digest(&serde_json::to_vec(&manifest).ok()?)
    {
        return None;
    }
    Some(bytes)
}

pub(crate) async fn get(root: &Path, path: &str) -> GatewayResponse {
    let root = root.to_owned();
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let Ok(root) = root.canonicalize() else {
            return gateway::error(StatusCode::SERVICE_UNAVAILABLE, "Workspace unavailable");
        };
        if path == "/api/factor-research/overview" {
            return gateway::json_response(&overview(&root));
        }
        match path.strip_prefix(STUDIES).and_then(|id| study(&root, id)) {
            Some(bytes) => native_response(StatusCode::OK, Bytes::from(bytes)),
            None => gateway::error(
                StatusCode::NOT_FOUND,
                "Study missing or failed integrity checks",
            ),
        }
    })
    .await
    .unwrap_or_else(|_| gateway::error(StatusCode::INTERNAL_SERVER_ERROR, "Study read failed"))
}
