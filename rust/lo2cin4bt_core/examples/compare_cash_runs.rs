//! Compare two cash runtime folders by candidate identity. Read-only.
//! No tolerance for financial rows. Report every column name that differs.
use parquet::file::reader::{FileReader, SerializedFileReader};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Path, PathBuf},
};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
fn inventory(root: &Path) -> Result<BTreeMap<String, (PathBuf, Value)>> {
    let mut items = BTreeMap::new();
    for item in fs::read_dir(root)? {
        let entry = item?;
        if !entry.file_type()?.is_dir() {
            continue;
        }
        let dir = entry.path();
        let report: Value =
            serde_json::from_slice(&fs::read(dir.join("cash_performance.v1.json"))?)?;
        let key = report["candidate_id"]
            .as_str()
            .ok_or("missing candidate")?
            .to_owned();
        if items.insert(key, (dir, report)).is_some() {
            return Err("duplicate identity".into());
        }
    }
    if items.is_empty() {
        return Err("no candidates".into());
    }
    Ok(items)
}
fn file(path: &Path) -> Result<SerializedFileReader<fs::File>> {
    Ok(SerializedFileReader::new(fs::File::open(path)?)?)
}
fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).map(PathBuf::from).collect();
    let [original, rerun] = args.as_slice() else {
        return Err("REFERENCE_ROOT CANDIDATE_ROOT".into());
    };
    let baseline = inventory(original)?;
    let current = inventory(rerun)?;
    let mut valid = baseline.keys().eq(current.keys());
    println!(
        "{}",
        json!({"reference":baseline.len(),"rerun":current.len(),"same_set":valid})
    );
    for (id, (dir, now)) in &current {
        let (reference, old) = baseline.get(id).ok_or("unknown candidate")?;
        for key in ["request_hash", "source_content_hash"] {
            valid &= old[key].is_string() && old[key] == now[key];
        }
        let mut delta = BTreeMap::new();
        for key in ["Annualized_return (CAGR)", "Sharpe", "Max_drawdown"] {
            let metric = |v: &Value| v["metrics"][key].as_f64().ok_or("missing numeric metric");
            let d = (metric(old)? - metric(now)?).abs();
            valid &= d <= 1e-10;
            delta.insert(key, d);
        }
        let mut tables = BTreeMap::new();
        for name in [
            "cash_equity_curve",
            "cash_valuation_series",
            "cash_execution_projection",
            "cash_financial_events",
            "cash_fill_lineage",
        ] {
            let folder = if name == "cash_equity_curve" {
                "."
            } else if name == "cash_valuation_series" {
                "cash_valuation_series.v1"
            } else {
                "published"
            };
            let filename = format!("{folder}/{name}.v1.parquet");
            let a = file(&reference.join(&filename))?;
            let b = file(&dir.join(&filename))?;
            let count = a.metadata().file_metadata().num_rows();
            let actual = b.metadata().file_metadata().num_rows();
            let mut first = None;
            let mut differing = BTreeSet::new();
            let mut differences = 0usize;
            let mut rows = 0i64;
            for (i, (x, y)) in a.get_row_iter(None)?.zip(b.get_row_iter(None)?).enumerate() {
                let (x, y) = (x?, y?);
                rows += 1;
                if x == y {
                    continue;
                }
                first.get_or_insert(i);
                differences += 1;
                for ((k, l), (j, r)) in x.get_column_iter().zip(y.get_column_iter()) {
                    if k != j || l != r {
                        differing.insert(k.clone());
                    }
                }
            }
            let same_schema =
                a.metadata().file_metadata().schema() == b.metadata().file_metadata().schema();
            valid &= differences == 0 && count == actual && rows == count && same_schema;
            tables.insert(
                name,
                json!({"rows":rows,"expected":count,"actual":actual,"schema":same_schema,
                "first_difference":first,"different_rows":differences,"columns":differing}),
            );
        }
        println!(
            "{}",
            json!({"candidate":id,"metric_abs_delta":delta,"tables":tables,
            "request_hash":[old["request_hash"],now["request_hash"]],"source":[old["source_content_hash"],now["source_content_hash"]]})
        );
    }
    if !valid {
        return Err("incomplete or different cash runs".into());
    }
    Ok(())
}
