//! A sealed provider path is provenance, never authority to read outside the bundle.
use serde_json::Value;
use std::path::{Path, PathBuf};

pub(crate) fn contract_sha256() -> &'static str {
    static DIGEST: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
        use sha2::{Digest, Sha256};
        let schema = include_bytes!(
            "../../../../backtester/contracts/runtime/engine-request-v2.schema.json"
        );
        format!("{:x}", Sha256::digest(schema))
    });
    &DIGEST
}

pub(crate) fn historical(policy: &Value) -> bool {
    policy["basis_tail"]["basis_asof_policy"] == "historical_cutoff"
}

// One request per symbol covers the entire historical range. Never interpret
// missing legacy tail receipts as proof of a historical cutoff.
fn validate_historical(policy: &Value, source: &[Value]) -> Result<(), String> {
    use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
    let tail = &policy["basis_tail"];
    let instant = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<DateTime<Utc>>().ok())
            .ok_or("Invalid historical stock receipt timestamp")
    };
    let after = |v: &Value| {
        v.as_str()
            .and_then(|s| s.parse::<NaiveDate>().ok())
            .and_then(|d| d.succ_opt())
            .map(|d| d.and_time(NaiveTime::MIN).and_utc())
            .ok_or("Invalid historical stock cutoff date")
    };
    let start = instant(&tail["history_start"])?;
    let end = after(&tail["score_end"])?;
    let required_end = after(&policy["basis_asof"])?;
    let basis_date = required_end
        .date_naive()
        .pred_opt()
        .ok_or("Invalid required end")?;
    if start >= end
        || end > required_end
        || instant(&tail["end_exclusive"])? != end
        || instant(&tail["required_end_exclusive"])? != required_end
        || tail["contract_sha256"] != contract_sha256()
        || tail["engine_version"] != env!("CARGO_PKG_VERSION")
        || tail["retrieved_at_utc"]
            != source.last().ok_or("Missing stock receipt")?["retrieved_at_utc"]
    {
        return Err("Historical stock receipt window or engine contract differs".into());
    }
    for receipt in source {
        if instant(&receipt["window"]["start"])? != start
            || instant(&receipt["window"]["end_exclusive"])? != required_end
            || instant(&receipt["retrieved_at_utc"])?.date_naive() < basis_date
        {
            return Err("Historical stock source receipt does not cover the required range".into());
        }
    }
    Ok(())
}

pub(crate) fn receipts(policy: &Value) -> Result<Vec<&Value>, String> {
    let source = policy["source_cache_units"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("Missing stock source receipts")?;
    let tail = &policy["basis_tail"];
    let ends = match tail.get("receipts") {
        Some(Value::Array(rows))
            if rows.is_empty() == historical(policy)
                && tail.get("path").is_none()
                && tail.get("sha256").is_none() =>
        {
            if historical(policy) {
                validate_historical(policy, source)?;
            }
            rows.as_slice()
        }
        None if !historical(policy)
            && policy["schema_version"] == "stock_price_basis_policy.v3" =>
        {
            std::slice::from_ref(tail)
        }
        _ => return Err("Invalid stock basis tail receipts".into()),
    };
    let rows: Vec<_> = source.iter().chain(ends).collect();
    for row in &rows {
        if row["path"].as_str().is_none_or(|p| p.is_empty())
            || !row["sha256"].as_str().is_some_and(|h| {
                h.len() == 64
                    && h.bytes()
                        .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            })
        {
            return Err("Invalid stock receipt identity".into());
        }
    }
    Ok(rows)
}

pub(crate) fn location(row: &Value, root: &Path) -> Result<PathBuf, String> {
    let raw = row["path"].as_str().ok_or("Invalid stock receipt path")?;
    let sha = row["sha256"].as_str().ok_or("Missing digest")?;
    if sha.len() != 64
        || !sha
            .bytes()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        return Err("Invalid stock receipt digest".into());
    }
    let normalized = raw.replace('\\', "/");
    if normalized.starts_with("provider_receipts/") || normalized.contains("/provider_receipts/") {
        let key = if raw.starts_with("provider_receipts/") {
            raw.to_owned()
        } else {
            let owner = root
                .ancestors()
                .find(|p| {
                    p.parent()
                        .is_some_and(|base| base.ends_with("outputs/app/run_snapshots"))
                })
                .and_then(Path::file_name)
                .and_then(|s| s.to_str())
                .ok_or("Missing receipt owner")?;
            let saved = crate::saved_result_path::snapshot_relative(raw, owner)
                .ok_or("Invalid stock receipt owner")?;
            let prefix = crate::saved_result_path::snapshot_relative(
                &root.join("receipt").to_string_lossy(),
                owner,
            )
            .ok_or("Invalid stock receipt root")?;
            saved
                .strip_prefix(prefix.strip_suffix("receipt").unwrap())
                .ok_or("Stock receipt bundle differs")?
                .to_owned()
        };
        let index = key
            .strip_prefix("provider_receipts/yahoo_execution_")
            .or_else(|| key.strip_prefix("provider_receipts/yahoo_tail_"))
            .and_then(|s| s.strip_suffix(".json"))
            .ok_or("Invalid Yahoo receipt key")?;
        if index.is_empty() || !index.bytes().all(|b| b.is_ascii_digit()) {
            return Err("Invalid Yahoo receipt index".into());
        }
        return Ok(key.into());
    }
    if normalized.split('/').any(|s| matches!(s, "." | "..")) {
        return Err("Unsafe stock receipt path".into());
    }
    if let Ok(relative) = Path::new(raw).strip_prefix(root) {
        if crate::saved_result_path::relative_path(&relative.to_string_lossy().replace('\\', "/")) {
            return Ok(relative.to_owned());
        }
        return Err("Invalid legacy receipt path".into());
    }
    // Legacy externally staged Parquet receipts are content addressed.
    if !normalized.ends_with(".parquet") {
        return Err("Invalid stock receipt layout".into());
    }
    Ok(Path::new("source-receipts").join(format!("{sha}.parquet")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn single_tail_moves_by_digest_only() {
        let row = json!({"path":"C:/old/cache/x.parquet","sha256":"a".repeat(64)});
        let mut policy = json!({"schema_version":"stock_price_basis_policy.v3","source_cache_units":[row],"basis_tail":row});
        let rows = receipts(&policy).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(
            location(rows[1], Path::new("new")).unwrap(),
            Path::new("source-receipts").join(format!("{}.parquet", "a".repeat(64)))
        );
        policy["basis_tail"]["receipts"] = json!([row]);
        assert!(receipts(&policy).is_err());
        policy["basis_tail"] = json!({"receipts":[row]});
        assert_eq!(receipts(&policy).unwrap().len(), 2);
        policy["basis_tail"]["receipts"][0]["sha256"] = json!("../bad");
        assert!(receipts(&policy).is_err());
    }
    #[test]
    fn preserve_current_and_reject_incomplete() {
        let row = json!({"path":"local/receipt","sha256":"b".repeat(64)});
        assert_eq!(
            location(&row, Path::new("local")).unwrap(),
            Path::new("receipt")
        );
        assert!(receipts(&json!({"source_cache_units":[row],"basis_tail":{}})).is_err());
        assert!(receipts(&json!({"source_cache_units":[],"basis_tail":row})).is_err());
    }
}
