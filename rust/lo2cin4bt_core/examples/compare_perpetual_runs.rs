//! Read-only comparison of two native perpetual matrix result directories.
#[path = "../../saved_result_path.rs"]
mod saved_result_path;
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn index(path: &Path) -> Result<BTreeMap<String, Value>> {
    let report: Value = serde_json::from_slice(&fs::read(path)?)?;
    let root = report.get("result").unwrap_or(&report);
    let mut rows = BTreeMap::new();
    let items = if root.get("perpetual_backtest_result").is_some() {
        std::slice::from_ref(root)
    } else {
        root["results"].as_array().ok_or("no matrix")?.as_slice()
    };
    for row in items {
        if row["result_validation"]["status"] != "valid" {
            return Err("invalid result".into());
        }
        let r = &row["perpetual_backtest_result"];
        if r["status"] != "complete" {
            return Err("incomplete candidate".into());
        }
        let id = r["candidate_id"].as_str().ok_or("missing candidate")?;
        if rows.insert(id.to_owned(), r.clone()).is_some() {
            return Err("duplicate candidate".into());
        }
    }
    if rows.is_empty() || root["candidate_count"] != rows.len() {
        return Err("incomplete result".into());
    }
    Ok(rows)
}
fn read(root: &Path, spec: &Value) -> Result<SerializedFileReader<fs::File>> {
    let raw = spec["path"].as_str().ok_or("no path")?;
    let base = root.canonicalize()?;
    let managed = base
        .ancestors()
        .find(|p| p.ends_with("managed") || p.ends_with("managed_artifacts"))
        .map(Path::to_owned)
        .unwrap_or_else(|| base.parent().unwrap().join("managed"));
    let managed = managed.canonicalize()?;
    let path = if let Some(run) = managed.ancestors().find(|p| {
        p.parent()
            .is_some_and(|d| d.ends_with("outputs/app/run_snapshots"))
    }) {
        let name = run
            .file_name()
            .and_then(|n| n.to_str())
            .ok_or("no run id")?;
        let key = saved_result_path::snapshot_relative(raw, name).ok_or("invalid locator")?;
        run.parent()
            .unwrap()
            .parent()
            .unwrap()
            .join(key)
            .canonicalize()?
    } else if saved_result_path::relative_path(raw) {
        managed.join(raw).canonicalize()?
    } else if Path::new(raw).is_absolute() {
        Path::new(raw).canonicalize()?
    } else {
        return Err("invalid artifact path".into());
    };
    if !path.starts_with(&managed) {
        return Err("artifact outside managed root".into());
    }
    let digest = format!("sha256:{:x}", Sha256::digest(fs::read(&path)?));
    if spec["sha256"] != digest {
        return Err("digest mismatch".into());
    }
    let table = SerializedFileReader::new(fs::File::open(path)?)?;
    if spec["row_count"] != table.metadata().file_metadata().num_rows() {
        return Err("incorrect table count".into());
    }
    Ok(table)
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [old_path, new_path] = args.as_slice() else {
        return Err("OLD.json NEW.json".into());
    };
    let baseline = index(old_path)?;
    let current = index(new_path)?;
    let mut valid = baseline.keys().eq(current.keys());
    let mut totals = BTreeMap::new();
    for (id, now) in &current {
        let old = baseline.get(id).ok_or("unexpected candidate")?;
        let mut identity_errors = Vec::new();
        for key in [
            "request_hash",
            "request_id",
            "source_content_hash",
            "source_bundle_id",
        ] {
            if now[key].as_str().is_none_or(str::is_empty) || now[key] != old[key] {
                identity_errors.push(key);
            }
        }
        valid &= identity_errors.is_empty();
        let mut delta = BTreeMap::new();
        for key in ["Annualized_return (CAGR)", "Sharpe", "Max_drawdown"] {
            let metric = |v: &Value| v["summary"]["performance"][key].as_f64().ok_or("no metric");
            let d = (metric(now)? - metric(old)?).abs();
            valid &= d <= 1e-10;
            delta.insert(key, d);
        }
        let mut columns = BTreeSet::new();
        let mut first = None;
        for key in [
            "execution_equity_curve",
            "perpetual_account_history",
            "perpetual_fills",
            "perpetual_orders",
            "perpetual_trade_cycles",
            "perpetual_valuation_series",
        ] {
            let a = read(old_path, &old["artifacts"][key])?;
            let b = read(new_path, &now["artifacts"][key])?;
            let ma = a.metadata().file_metadata();
            let mb = b.metadata().file_metadata();
            valid &= ma.num_rows() == mb.num_rows() && ma.schema() == mb.schema();
            let mut n = 0i64;
            for (x, y) in a.get_row_iter(None)?.zip(b.get_row_iter(None)?) {
                let (x, y) = (x?, y?);
                if x != y {
                    first.get_or_insert((key, n));
                    for ((k, v), (j, w)) in x.get_column_iter().zip(y.get_column_iter()) {
                        if k != j || v != w {
                            columns.insert(k.clone());
                        }
                    }
                }
                n += 1;
            }
            valid &= n == ma.num_rows() && n == mb.num_rows();
            *totals.entry(key).or_insert(0i64) += n;
        }
        valid &= first.is_none();
        println!(
            "{}",
            json!({"candidate":id,"identity_errors":identity_errors,"first_difference":first,"columns":columns,"metric_abs_delta":delta})
        );
    }
    println!(
        "{}",
        json!({"compared":current.len(),"counts":totals,"valid":valid})
    );
    if !valid {
        return Err("different matrix results".into());
    }
    Ok(())
}
