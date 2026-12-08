use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;

use bytes::Bytes;
use serde::Serialize;
use serde_json::{json, Value};

use super::filesystem::{directory, file_generation, read, safe_directory, Generation};
use super::{decode, digest, exact_json_numbers, manifest, query_params, valid_run_id, Package};

#[derive(Default)]
pub(super) struct Catalog {
    packages: HashMap<String, (Generation, Package)>,
    rows: HashMap<String, CatalogEntry>,
}

impl Catalog {
    pub(super) fn get(&mut self, root: &Path, query: &CatalogQuery) -> Option<Bytes> {
        let packages = root.join("result_packages");
        let registries = root.join("run_registry");
        let snapshots = root.join("run_snapshots");
        for path in [root.parent()?, root, &packages, &registries, &snapshots] {
            safe_directory(path)?;
        }
        let directory_times = || {
            Some([
                packages.metadata().ok()?.modified().ok()?,
                registries.metadata().ok()?.modified().ok()?,
            ])
        };
        let before = directory_times()?;
        let package_files = directory(&packages)?;
        let registry_files = directory(&registries)?;
        #[cfg(windows)]
        let registry_names: HashSet<_> = registry_files
            .keys()
            .map(|name| name.to_ascii_lowercase())
            .collect();
        let mut seen = HashSet::new();
        let mut changed = Vec::new();
        for (name, stamp) in package_files {
            let Some((run, extension)) = name.rsplit_once('.') else {
                continue;
            };
            if !extension.eq_ignore_ascii_case("json") {
                continue;
            }
            if extension != "json" || !valid_run_id(run) || !seen.insert(run.to_owned()) {
                return None;
            }
            let stamp = stamp?;
            if self.packages.get(run).is_none_or(|entry| entry.0 != stamp) {
                changed.push((run.to_owned(), name, stamp));
            }
        }
        for (run, stamp, package) in parallel_read(&changed, |(run, name, stamp)| {
            let package = manifest(&read(root, &packages.join(name), *stamp)?, run)?;
            Some((run.clone(), *stamp, package))
        })? {
            self.packages.insert(run, (stamp, package));
        }
        self.packages.retain(|run, _| seen.contains(run));
        let mut selected = Vec::new();
        for (run, package) in &self.packages {
            let kind = match package.1.workflow.as_str() {
                "single_backtest" | "parameter_matrix" => Kind::Sources,
                "strategy_composition" | "strategy_composition_analysis" => Kind::Results,
                _ => continue,
            };
            if kind != query.kind {
                continue;
            }
            let name = format!("{run}.json");
            let registry_stamp = match registry_files.get(&name) {
                Some(stamp) => Some((*stamp)?),
                #[cfg(windows)]
                None if registry_names.contains(&name.to_ascii_lowercase()) => return None,
                None => None,
            };
            selected.push((run, package, registry_stamp, self.rows.get(run)));
        }
        let updated = parallel_read(&selected, |(run, package, stamp, old)| {
            catalog_entry(root, run, package, query.kind, *stamp, *old)
        })?;
        let runs: Vec<_> = selected
            .into_iter()
            .map(|(run, _, _, _)| run.clone())
            .collect();
        for (run, entry) in runs.into_iter().zip(updated) {
            if let Some(entry) = entry {
                self.rows.insert(run, entry);
            }
        }
        if directory_times()? != before {
            return None;
        }
        self.rows.retain(|run, _| seen.contains(run));
        // Only rows observed in this pass qualify, even when a package changes workflow.
        let mut groups: BTreeMap<String, Vec<&CatalogRow>> = BTreeMap::new();
        for (run, entry) in &self.rows {
            let package = self.packages.get(run)?;
            if entry.stamp.0 == package.0 && entry.kind == query.kind {
                let key = if query.kind == Kind::Sources {
                    &entry.row.series_id
                } else {
                    run
                };
                groups.entry(key.clone()).or_default().push(&entry.row);
            }
        }
        catalog_page(groups, query)
    }
}

// These independent reads run only inside the gateway blocking pool. A
// bounded fan-out keeps catalog validation from serializing local filesystem I/O.
fn parallel_read<T: Sync, R: Send>(
    values: &[T],
    read: impl Fn(&T) -> Option<R> + Sync,
) -> Option<Vec<R>> {
    if values.len() < 64 {
        return values.iter().map(read).collect();
    }
    let workers = std::thread::available_parallelism().ok()?.get().min(8);
    std::thread::scope(|scope| {
        let handles: Vec<_> = values
            .chunks(values.len().div_ceil(workers))
            .map(|chunk| scope.spawn(|| chunk.iter().map(&read).collect::<Option<Vec<_>>>()))
            .collect();
        let mut out = Vec::with_capacity(values.len());
        for handle in handles {
            out.extend(handle.join().ok()??);
        }
        Some(out)
    })
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Kind {
    Sources,
    Results,
}

pub(super) struct CatalogQuery {
    kind: Kind,
    words: Vec<String>,
    page: u64,
    size: usize,
    history: bool,
}

impl CatalogQuery {
    pub(super) fn parse(query: &str) -> Option<Self> {
        let params = query_params(query)?;
        let kind = match params.get("kind").map(String::as_str).unwrap_or("sources") {
            "sources" => Kind::Sources,
            "results" => Kind::Results,
            _ => return None,
        };
        let q = params.get("q").map(String::as_str).unwrap_or("");
        if q.chars().count() > 200 {
            return None;
        }
        let page = params
            .get("page")
            .map_or(Some(1), |value| value.parse::<u64>().ok())?;
        let size = params
            .get("page_size")
            .map_or(Some(10), |value| value.parse::<usize>().ok())?;
        if page == 0 || !matches!(size, 10 | 20 | 50) {
            return None;
        }
        let history = match params
            .get("include_history")
            .map(|s| s.to_ascii_lowercase())
            .as_deref()
        {
            None | Some("0" | "off" | "f" | "false" | "n" | "no") => false,
            Some("1" | "on" | "t" | "true" | "y" | "yes") => true,
            _ => return None,
        };
        Some(Self {
            kind,
            words: words(&normalized_text(q)?).map(str::to_owned).collect(),
            page,
            size,
            history,
        })
    }
}

#[derive(Serialize)]
struct CatalogRow {
    run_id: String,
    label: String,
    created_at: String,
    candidate_count: usize,
    workflow: String,
    series_id: String,
    series_status: &'static str,
}

type CatalogStamp = (Generation, Option<Generation>, Option<Generation>);

struct CatalogEntry {
    stamp: CatalogStamp,
    kind: Kind,
    row: CatalogRow,
}

fn catalog_entry(
    root: &Path,
    run: &str,
    package: &(Generation, Package),
    kind: Kind,
    registry_stamp: Option<Generation>,
    old: Option<&CatalogEntry>,
) -> Option<Option<CatalogEntry>> {
    let registry = root.join("run_registry").join(format!("{run}.json"));
    let snapshot_dir = root.join("run_snapshots").join(run);
    let snapshot = snapshot_dir.join("strategy_run.json");
    let snapshot_stamp = match snapshot_dir.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
        _ => {
            safe_directory(&snapshot_dir)?;
            file_generation(&snapshot)?
        }
    };
    let stamp = (package.0, registry_stamp, snapshot_stamp);
    if old.is_some_and(|entry| entry.stamp == stamp) {
        return Some(None);
    }
    let entry = if let Some(registry_stamp) = registry_stamp {
        let raw = read(root, &registry, registry_stamp)?;
        decode(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))?
    } else {
        json!({})
    };
    let entry = entry.as_object()?;
    let mut label = run;
    for key in ["display_label", "semantic_label"] {
        match entry.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(value)) if value.is_empty() => {}
            Some(Value::String(value)) => {
                label = value;
                break;
            }
            _ => return None,
        }
    }
    let created = entry.get("created_at").map_or(Some(""), Value::as_str)?;
    let mut identity = None;
    if let Some(file) = snapshot_stamp {
        if (2..=2 * 1024 * 1024).contains(&file.size) {
            let raw = read(root, &snapshot, file)?;
            identity = series_identity(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))?;
        }
    }
    let (series_id, series_status) = match identity {
        Some((id, workflow)) if kind == Kind::Results || workflow == package.1.workflow => {
            (id, "verified")
        }
        _ if kind == Kind::Sources => (
            format!("isolated-package-sha256:{}", digest(run.as_bytes())),
            "isolated",
        ),
        _ => (
            format!("isolated-run-sha256:{}", digest(run.as_bytes())),
            "isolated",
        ),
    };
    Some(Some(CatalogEntry {
        stamp,
        kind,
        row: CatalogRow {
            run_id: run.to_owned(),
            label: label.to_owned(),
            created_at: created.to_owned(),
            candidate_count: package.1.candidate_count,
            workflow: package.1.workflow.clone(),
            series_id,
            series_status,
        },
    }))
}

fn series_identity(raw: &[u8]) -> Option<Option<(String, String)>> {
    exact_json_numbers(raw)?;
    let mut value = decode(raw)?;
    if value["schema_version"] != "strategy_run" {
        return Some(None);
    }
    let Some(platform) = value.get_mut("platform").and_then(Value::as_object_mut) else {
        return Some(None);
    };
    let workflow = match platform.get("workflow_id") {
        None | Some(Value::Null) => return Some(None),
        Some(value) => value.as_str()?.to_owned(),
    };
    if workflow.is_empty() {
        return Some(None);
    }
    for key in ["created_at", "display_label", "is_default", "run_type"] {
        platform.remove(key);
    }
    if let Some(meta) = value.get_mut("metadata").and_then(Value::as_object_mut) {
        for key in ["example", "local_research_only", "notes"] {
            meta.remove(key);
        }
    }
    let mut canonical = String::new();
    python_json(&value, &mut canonical)?;
    Some(Some((
        format!("strategy-run-sha256:{}", digest(canonical.as_bytes())),
        workflow,
    )))
}

// Python sorts mapping keys and uses signed, at-least-two-digit exponents.
pub(super) fn python_json(value: &Value, out: &mut String) -> Option<()> {
    match value {
        Value::Object(map) => {
            out.push('{');
            for (index, (key, item)) in map.iter().enumerate() {
                if index != 0 {
                    out.push(',');
                }
                out.push_str(&serde_json::to_string(key).ok()?);
                out.push(':');
                python_json(item, out)?;
            }
            out.push('}');
        }
        Value::Array(items) => {
            out.push('[');
            for (index, item) in items.iter().enumerate() {
                if index != 0 {
                    out.push(',');
                }
                python_json(item, out)?;
            }
            out.push(']');
        }
        Value::Number(number) if number.is_f64() => {
            python_float(number.as_f64()?, out)?;
        }
        _ => out.push_str(&serde_json::to_string(value).ok()?),
    }
    Some(())
}

pub(super) fn python_float(value: f64, out: &mut String) -> Option<()> {
    let text = format!("{value:?}");
    let (mantissa, exponent) = match text.split_once('e') {
        Some((mantissa, exponent)) => (mantissa, Some(exponent.parse::<i32>().ok()?)),
        None => (text.as_str(), None),
    };
    let unsigned = mantissa.trim_start_matches('-');
    let fractional = unsigned.split_once('.').map_or(0, |(_, part)| part.len());
    let digits: u128 = unsigned.replace('.', "").parse().ok()?;
    let scale = exponent.unwrap_or(0) - i32::try_from(fractional).ok()?;
    // Rust and Python can choose different shortest decimals at an exact
    // midpoint. Leave these rare identities to Python.
    if digits != 0
        && [2 * digits - 1, 2 * digits + 1]
            .into_iter()
            .any(|midpoint| {
                decimal_midpoint(midpoint, scale).is_some_and(|number| number == value.abs())
            })
    {
        return None;
    }
    out.push_str(mantissa);
    if let Some(exponent) = exponent {
        out.push_str(&format!("e{exponent:+03}"));
    }
    Some(())
}

fn decimal_midpoint(numerator: u128, scale: i32) -> Option<f64> {
    // Rewrite numerator * 10^scale / 2 as an odd integer times a power of 2.
    let fives = 5u128.checked_pow(scale.unsigned_abs())?;
    let significant = if scale >= 0 {
        numerator.checked_mul(fives)?
    } else {
        if numerator % fives != 0 {
            return None;
        }
        numerator / fives
    };
    (significant < (1 << 53)).then(|| significant as f64 * 2f64.powi(scale - 1))
}

// Keep the native tokenizer within a subset where NFKC and Python casefold
// are identical to these mappings. The worker handles other Unicode text.
fn normalized_text(value: &str) -> Option<String> {
    value
        .chars()
        .map(|c| match c {
            '\0'..='\x7f' => Some(c.to_ascii_lowercase()),
            '\u{ff01}'..='\u{ff5e}' => {
                Some(char::from_u32(c as u32 - 0xfee0)?.to_ascii_lowercase())
            }
            '\u{4e00}'..='\u{9fa5}' => Some(c),
            '\u{3c3}' | '\u{3c2}' | '\u{3a3}' => Some('\u{3c3}'),
            '\u{3000}' => Some(' '),
            _ => None,
        })
        .collect()
}

fn words(value: &str) -> impl Iterator<Item = &str> {
    value
        .split(|c: char| !(c.is_alphanumeric() || c == '_'))
        .filter(|word| !word.is_empty())
}

fn matches(row: &CatalogRow, tokens: &[String]) -> Option<bool> {
    if tokens.is_empty() {
        return Some(true);
    }
    let label = normalized_text(&row.label)?;
    let run = row.run_id.to_ascii_lowercase();
    Some(tokens.iter().all(|token| {
        words(&label)
            .chain(words(&run))
            .any(|word| word.contains(token))
    }))
}

fn run_order(row: &CatalogRow) -> (&str, &str) {
    (&row.created_at, &row.run_id)
}

fn catalog_page(groups: BTreeMap<String, Vec<&CatalogRow>>, query: &CatalogQuery) -> Option<Bytes> {
    let mut groups: Vec<_> = groups.into_values().collect();
    for group in &mut groups {
        group.sort_by_key(|row| std::cmp::Reverse(run_order(row)));
    }
    groups.sort_by_key(|group| std::cmp::Reverse(run_order(group[0])));
    let mut total_rows = 0u64;
    let mut page_rows = Vec::new();
    let start = (query.page - 1).saturating_mul(query.size as u64);
    for group in groups {
        let mut matching = Vec::new();
        for (index, row) in group.iter().enumerate() {
            if matches(row, &query.words)? {
                matching.push(index);
            }
        }
        if query.kind == Kind::Sources && !query.history && !matching.is_empty() {
            matching = vec![0];
        }
        for index in matching {
            if total_rows >= start && page_rows.len() < query.size {
                page_rows.push(CatalogPageRow {
                    row: group[index],
                    history_count: group.len(),
                    is_latest: index == 0,
                    series_rank: index + 1,
                    latest_run_id: &group[0].run_id,
                });
            }
            total_rows += 1;
        }
    }
    let raw = serde_json::to_vec(&json!({
        "rows": page_rows, "page": query.page, "page_size": query.size, "total_rows": total_rows,
    }))
    .ok()?;
    // Python enforces the budget with ASCII escaping and spaced separators.
    (raw.len() <= 512 * 1024 / 6).then(|| Bytes::from(raw))
}

#[derive(Serialize)]
struct CatalogPageRow<'a> {
    #[serde(flatten)]
    row: &'a CatalogRow,
    history_count: usize,
    is_latest: bool,
    series_rank: usize,
    latest_run_id: &'a str,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn snapshot_fingerprints_use_python_number_spelling_or_fall_back() {
        let value =
            decode(br#"{"small":1e-7,"large":1e20,"integer":18446744073709551615}"#).unwrap();
        let mut json = String::new();
        python_json(&value, &mut json).unwrap();
        assert_eq!(
            json,
            r#"{"integer":18446744073709551615,"large":1e+20,"small":1e-07}"#
        );
        assert!(python_float(1_005_599_522_836_961.2, &mut String::new()).is_none());
        assert!(exact_json_numbers(br#"{"integer":18446744073709551616}"#).is_none());
        assert!(exact_json_numbers(br#"{"integer":-0}"#).is_none());
    }
}
