//! Bounded account pages from the exact committed candidate. No runtime journal reads.
use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::{Path, PathBuf};

use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::backtest::publication::{storage_id, valid_run_id};
use super::selected_replay::{
    fenced, load_package, measure, one, read_json, rows, verified_record,
};

mod cash;
mod perpetual;

fn error(e: impl std::fmt::Display) -> String {
    e.to_string()
}
fn text(v: &Value) -> Result<&str, String> {
    v.as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "Missing account field".into())
}

struct Source<'a> {
    root: &'a Path,
    run: &'a str,
    candidate: &'a str,
    workflow: &'a str,
    section: &'a str,
    records: &'a [Value],
    refs: &'a [Value],
    canceled: &'a dyn Fn() -> bool,
}

impl Source<'_> {
    fn record(&self, kind: &str) -> Result<&Value, String> {
        let record = one(self.records, |r| {
            r["artifact_type"] == kind && r["candidate_id"] == self.candidate
        })?;
        if !self.refs.contains(&record["relative_path"])
            || !text(&record["relative_path"])?
                .starts_with(&format!("run_snapshots/{}/managed_artifacts/", self.run))
        {
            return Err(format!("Uncommitted candidate artifact {kind}"));
        }
        Ok(record)
    }

    fn json(&self, record: &Value) -> Result<Value, String> {
        let (_, file) = verified_record(self.root, record, self.canceled)?;
        let body: Value = serde_json::from_reader(std::io::BufReader::new(file)).map_err(error)?;
        if body["schema_version"] != record["schema_version"] {
            return Err("Account schema mismatch".into());
        }
        Ok(body)
    }

    fn control(&self, kind: &str) -> Result<Value, String> {
        let record = one(self.records, |r| {
            r["artifact_type"] == kind && r["candidate_id"].is_null()
        })?;
        let body = self.json(record)?;
        if !text(&record["relative_path"])?.starts_with(&format!("run_snapshots/{}/", self.run))
            || body["run_id"] != self.run
        {
            return Err("Account control owner mismatch".into());
        }
        Ok(body)
    }

    fn table(&self, record: &Value) -> Result<Table<'_>, String> {
        let (_, file) = verified_record(self.root, record, self.canceled)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file).map_err(error)?;
        let total = usize::try_from(reader.metadata().file_metadata().num_rows()).map_err(error)?;
        if record["row_count"] != total {
            return Err("Account row count mismatch".into());
        }
        Ok(Table {
            reader,
            total,
            canceled: self.canceled,
        })
    }
}

struct Row<'a>(&'a RecordBatch, usize);
impl Row<'_> {
    fn get(&self, name: &str) -> Result<Value, String> {
        let column = self
            .0
            .column_by_name(name)
            .ok_or_else(|| format!("Missing account column {name}"))?;
        crate::detail::detail_arrow_value(column.as_ref(), self.1)
    }
    fn value(&self) -> Result<Value, String> {
        let mut row = serde_json::Map::new();
        for name in self.0.schema().fields().iter().map(|f| f.name()) {
            row.insert(name.clone(), self.get(name)?);
        }
        Ok(Value::Object(row))
    }
}

struct Table<'a> {
    reader: ParquetRecordBatchReaderBuilder<File>,
    total: usize,
    canceled: &'a dyn Fn() -> bool,
}
impl Table<'_> {
    // Decode only the selected range for a plain page. Filtered pages count
    // matches across batches but keep only the requested rows in memory.
    fn scan(
        self,
        page: Option<&Page>,
        mut visit: impl FnMut(usize, Row<'_>) -> Result<(), String>,
    ) -> Result<(), String> {
        let start = page.map_or(0, |p| p.offset).min(self.total);
        let end = page.map_or(self.total, |p| p.end()).min(self.total);
        if start == end {
            return Ok(());
        }
        let mut position = start;
        for batch in self
            .reader
            .with_offset(start)
            .with_limit(end - start)
            .with_batch_size(512)
            .build()
            .map_err(error)?
        {
            if (self.canceled)() {
                return Err("Account read canceled".into());
            }
            let batch = batch.map_err(error)?;
            for i in 0..batch.num_rows() {
                visit(position, Row(&batch, i))?;
                position += 1;
            }
        }
        if position != end {
            return Err("Truncated account table".into());
        }
        Ok(())
    }
}

type Query = BTreeMap<String, String>;
struct Page {
    offset: usize,
    size: usize,
    cursor: Option<String>,
    binding: String,
}
impl Page {
    fn new(src: &Source, query: &mut Query, commit: &Value) -> Result<Self, String> {
        let size = query
            .remove("page_size")
            .map_or(Ok(50), |n| n.parse::<usize>())
            .map_err(error)?;
        let number = query
            .remove("page")
            .map_or(Ok(1), |n| n.parse::<usize>())
            .map_err(error)?;
        let cursor = query.remove("cursor");
        if !(1..=200).contains(&size) || number == 0 || (cursor.is_some() && number != 1) {
            return Err("Invalid account page".into());
        }
        let binding = json!([src.run, src.candidate, src.section, commit, size, query]).to_string();
        let mut page = Self {
            size,
            cursor,
            offset: (number - 1).checked_mul(size).ok_or("Page overflow")?,
            binding,
        };
        if let Some(token) = &page.cursor {
            page.offset = token
                .split_once('.')
                .ok_or("Invalid cursor")?
                .0
                .parse()
                .map_err(error)?;
            if page.offset == 0 || *token != page.token(page.offset) {
                return Err("Wrong account cursor".into());
            }
        }
        page.offset.checked_add(size).ok_or("Page overflow")?;
        Ok(page)
    }
    fn end(&self) -> usize {
        self.offset + self.size
    }
    fn includes(&self, n: usize) -> bool {
        (self.offset..self.end()).contains(&n)
    }
    fn token(&self, offset: usize) -> String {
        format!(
            "{offset}.{:x}",
            Sha256::digest(format!("{}:{offset}", self.binding))
        )
    }
    fn next(&self, total: usize) -> Option<String> {
        (self.end() < total).then(|| self.token(self.end()))
    }
}

pub(crate) fn run(input: Value, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
    let root = PathBuf::from(text(&input["app_root"])?)
        .canonicalize()
        .map_err(error)?;
    let run = text(&input["run_id"])?;
    let candidate = text(&input["candidate_id"])?;
    let (_, workflow, _) = crate::candidate_identity::parse_candidate_id(candidate)?;
    if !valid_run_id(run) || !matches!(workflow, "single_backtest" | "parameter_matrix") {
        return Err("Invalid account identity".into());
    }
    let path = fenced(&root, Path::new(&format!("result_packages/{run}.json")))?;
    let package = load_package(&path, run)?;
    let registry = fenced(&root, Path::new(&format!("run_registry/{run}.json")))?;
    let entry = read_json(&registry)?;
    let commit = &package["registry_commit_hash"];
    if package["workflow"] != workflow
        || entry["status"] != "completed"
        || entry["run_id"] != run
        || *commit != measure(&registry, canceled)?.1
    {
        return Err("Account registry mismatch".into());
    }
    let owner = one(rows(&package["candidates"])?, |r| {
        r["candidate_id"] == candidate
    })?;
    let src = Source {
        root: &root,
        run,
        candidate,
        workflow,
        section: text(&input["section"])?,
        records: rows(&package["artifacts"])?,
        refs: rows(&owner["artifact_refs"])?,
        canceled,
    };
    let mut paths = HashSet::new();
    for record in src.records {
        let path = text(&record["relative_path"])?;
        if !crate::saved_result_path::relative_path(path) || !paths.insert(path) {
            return Err("Invalid or duplicate committed path".into());
        }
    }
    let mut query: Query = serde_json::from_value(input["query"].clone()).map_err(error)?;
    let page = Page::new(&src, &mut query, commit)?;
    let result = match entry["execution_backend"].as_str() {
        Some("rust_cash_ledger") if query.is_empty() => cash::read(&src, &page)?,
        Some("rust_perpetual_account") => perpetual::read(&src, &page, query)?,
        _ => return Err("Unsupported account request".into()),
    };
    if load_package(&path, run)? != package || *commit != measure(&registry, canceled)?.1 {
        return Err("Account changed during read".into());
    }
    Ok(result)
}
