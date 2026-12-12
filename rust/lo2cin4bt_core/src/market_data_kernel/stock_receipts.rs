//! A sealed provider path is provenance, never authority to read outside the bundle.
use serde_json::Value;
use std::path::{Path, PathBuf};

pub(crate) fn receipts(policy: &Value) -> Result<Vec<&Value>, String> {
    let source = policy["source_cache_units"]
        .as_array()
        .filter(|a| !a.is_empty())
        .ok_or("Missing stock source receipts")?;
    let tail = &policy["basis_tail"];
    let ends = match tail.get("receipts") {
        Some(Value::Array(rows))
            if !rows.is_empty() && tail.get("path").is_none() && tail.get("sha256").is_none() =>
        {
            rows.as_slice()
        }
        None if policy["schema_version"] == "stock_price_basis_policy.v3" => {
            std::slice::from_ref(tail)
        }
        _ => return Err("Invalid stock basis tail receipts".into()),
    };
    let rows: Vec<_> = source.iter().chain(ends).collect();
    for row in &rows {
        if !row["path"].as_str().is_some_and(|p| !p.is_empty())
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
    let path = Path::new(row["path"].as_str().ok_or("Invalid stock receipt path")?);
    if let Ok(relative) = path.strip_prefix(root) {
        return Ok(relative.to_owned());
    }
    let sha = row["sha256"].as_str().ok_or("Missing digest")?;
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
