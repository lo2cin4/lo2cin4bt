//! Verify tier-specific report and config identities against frozen input manifests.
//! Usage: check_report_pins ROOT WEBSITE_RELATIVE_PATH FREEZE.json [MORE.json...]
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, env, fs, path::Path};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn required(v: &Value) -> Result<&str> {
    v.as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "missing string".into())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().skip(1).collect();
    let [base, website, lists @ ..] = args.as_slice() else {
        return Err("ROOT WEBSITE FREEZE...".into());
    };
    let root = Path::new(base);
    let mut pins = BTreeMap::new();
    for list in lists {
        let data: Value = serde_json::from_slice(&fs::read(list)?)?;
        if data["schema"] != "input-freeze.v1" || data["unresolved"] != json!([]) {
            return Err("incomplete manifest".into());
        }
        for (path, row) in data["files"].as_object().ok_or("missing files")? {
            let sha = required(&row["sha256"])?;
            if pins
                .insert(path.to_owned(), sha.to_owned())
                .is_some_and(|prev| prev != sha)
            {
                return Err(format!("conflicting hash {path}").into());
            }
        }
    }
    let read = |path: &str| -> Result<Vec<u8>> {
        if !Path::new(path)
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
        {
            return Err("invalid relative path".into());
        }
        let bytes = fs::read(root.join(path))?;
        let hash = format!("{:x}", Sha256::digest(&bytes));
        if pins.get(path) != Some(&hash) {
            return Err(format!("unverified bytes {path}").into());
        }
        Ok(bytes)
    };
    let rows: Vec<Value> = serde_json::from_slice(&read(website)?)?;
    let mut result = BTreeMap::new();
    for row in rows {
        let code = required(&row["code"])?;
        let tier = required(&row["tier"])?;
        let key = format!("{code}-{tier}");
        let sha = required(&row["report_sha256"])?;
        let manifest = pins
            .iter()
            .find(|(p, h)| p.ends_with("/static-report-manifest.json") && *h == sha)
            .ok_or_else(|| format!("unmatched report {key}"))?
            .0;
        let report: Value = serde_json::from_slice(&read(manifest)?)?;
        if report["run_id"] != row["run_id"]
            || report["strategy_code"] != code
            || report["candidate_id"] != row["candidate_id"]
        {
            return Err(format!(
                "identity mismatch {key} {} {} {}",
                report["strategy_code"], report["run_id"], report["candidate_id"]
            )
            .into());
        }
        let prefix = manifest
            .strip_suffix("static-report-manifest.json")
            .unwrap();
        let refs = report["files_sha256"]
            .as_object()
            .filter(|m| !m.is_empty())
            .ok_or("missing report files")?;
        for (p, h) in refs {
            let path = format!("{prefix}{p}");
            if pins.get(&path).map(String::as_str) != Some(required(h)?) {
                return Err(format!("bad report reference {path}").into());
            }
            read(&path)?;
        }
        let mut config = None;
        if let Some(v) = row.get("config_sha256") {
            let sha = required(v)?;
            let path = pins
                .iter()
                .find(|(p, h)| p.ends_with(&format!("/{key}.json")) && *h == sha)
                .ok_or("unverified config")?
                .0;
            read(path)?;
            config = Some(path);
        }
        let summary =
            json!({"golden":row,"manifest":manifest,"verified_files":refs.len(),"config":config});
        if result.insert(key, summary).is_some() {
            return Err("duplicate tier".into());
        }
    }
    if result.is_empty() {
        return Err("empty reference".into());
    }
    println!("{}", serde_json::to_string_pretty(&result)?);
    Ok(())
}
