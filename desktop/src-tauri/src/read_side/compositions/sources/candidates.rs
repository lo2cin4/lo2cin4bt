use std::collections::{BTreeMap, HashSet};
use std::path::Path;

use serde_json::{json, value::RawValue, Value};

use super::{fits_ascii_json, registry};
use crate::read_side::catalog::python_json;
use crate::read_side::filesystem::read;
use crate::read_side::ordered_json::{compact, fields, object};
use crate::read_side::series::{track, unchanged, Evidence};
use crate::read_side::{decode, digest, manifest};

#[derive(Default)]
struct Candidate {
    config: Option<Value>,
    parameters: Option<(String, String)>,
    indicators: Vec<String>,
    label: Option<String>,
}

pub(super) fn page(
    root: &Path,
    run: &str,
    query: &str,
    page: usize,
    size: usize,
) -> Option<String> {
    if !query.is_ascii() {
        return None;
    }
    let mut evidence = Evidence::new();
    let path = root.join("result_packages").join(format!("{run}.json"));
    let raw = read(root, &path, track(root, &path, &mut evidence)?)?;
    let package = manifest(&raw, run)?;
    if !matches!(
        package.workflow.as_str(),
        "single_backtest" | "parameter_matrix"
    ) {
        return None;
    }
    let entry = registry(root, run, &mut evidence)?;
    let mut run_label = "";
    for key in ["display_label", "semantic_label"] {
        match entry.get(key) {
            None | Some(Value::Null) => {}
            Some(Value::String(value)) if value.is_empty() => {}
            Some(Value::String(value)) => {
                run_label = value;
                break;
            }
            _ => return None,
        }
    }
    let mut candidates: BTreeMap<_, Candidate> = package
        .candidate_refs
        .keys()
        .map(|id| (id.as_str(), Candidate::default()))
        .collect();
    for record in &package.records {
        let matrix = match record["schema_version"].as_str()? {
            "canonical_result_bundle.v1" => false,
            "portfolio_matrix_summary.v1" => true,
            _ => continue,
        };
        let path = super::super::artifact_path(root, run, record)?;
        let stamp = track(root, &path, &mut evidence)?;
        if stamp.size > 16 * 1024 * 1024 || record["size_bytes"].as_u64()? != stamp.size {
            return None;
        }
        let raw = read(root, &path, stamp)?;
        if record["content_hash"].as_str()?.strip_prefix("sha256:")? != digest(&raw) {
            return None;
        }
        let text = std::str::from_utf8(&raw).ok()?;
        let body = fields(text)?;
        let get = |key| {
            body.iter()
                .find(|(name, _)| name == key)
                .map(|(_, value)| value.get())
        };
        if decode(get("schema_version")?.as_bytes())? != record["schema_version"]
            || (matrix && get("run_id").is_some_and(|id| decode(id.as_bytes()) != Some(json!(run))))
        {
            return None;
        }
        let rows: Vec<&RawValue> =
            serde_json::from_str(get(if matrix { "rows" } else { "candidates" }).unwrap_or("[]"))
                .ok()?;
        let mut seen = HashSet::new();
        for raw in rows {
            let row = decode(raw.get().as_bytes())?;
            let id = match row.get("strategy_id") {
                Some(Value::String(id)) if !id.is_empty() => id,
                None | Some(Value::Null | Value::String(_)) if matrix => {
                    row["backtest_id"].as_str()?
                }
                _ => return None,
            };
            if !seen.insert(id.to_owned())
                || (matrix && row.get("backtest_id").is_some_and(|value| value != id))
            {
                return None;
            }
            let current = candidates.get_mut(id)?;
            let raw_fields = fields(raw.get())?;
            let raw_get = |key| {
                raw_fields
                    .iter()
                    .find(|(name, _)| name == key)
                    .map(|(_, value)| value.get())
            };
            if matrix {
                if let Some(params) = raw_get("semantic_combo") {
                    let parsed = row["semantic_combo"].as_object()?;
                    if let Some(names) = row.get("semantic_fields").filter(|v| !v.is_null()) {
                        let names = names.as_array()?;
                        let names_set: HashSet<_> =
                            names.iter().map(Value::as_str).collect::<Option<_>>()?;
                        if names.len() != names_set.len()
                            || (!names.is_empty()
                                && (names.len() != parsed.len()
                                    || parsed.keys().any(|key| !names_set.contains(key.as_str()))))
                        {
                            return None;
                        }
                    }
                    set_params(current, params)?;
                }
            } else if !row["config"].is_null() && row["config"] != json!({}) {
                let config = &row["config"];
                if !config.is_object()
                    || current.config.as_ref().is_some_and(|value| value != config)
                {
                    return None;
                }
                let raw_config = fields(raw_get("config")?)?;
                if let Some((_, params)) = raw_config
                    .iter()
                    .find(|(name, _)| name == "resolved_params")
                {
                    set_params(current, params.get())?;
                }
                match config["platform"].get("display_label") {
                    Some(Value::String(label)) if !label.is_empty() => {
                        current.label = Some(label.clone())
                    }
                    None | Some(Value::Null | Value::String(_)) => {}
                    _ => return None,
                }
                if fixed(&package.workflow, id, config) {
                    current.indicators = indicators(&raw_config)?;
                }
                current.config = Some(config.clone());
            }
        }
    }
    let mut rows = Vec::new();
    let mut count = 0;
    let offset = (page - 1).saturating_mul(size);
    for (id, candidate) in candidates {
        let label = candidate
            .label
            .as_deref()
            .unwrap_or(if run_label.is_empty() { id } else { run_label });
        let params = candidate.parameters.as_ref();
        let (ordered, canonical) = params.map_or(("{}", "{}"), |(wire, sorted)| {
            (wire.as_str(), sorted.as_str())
        });
        let fixed = candidate
            .config
            .as_ref()
            .is_some_and(|config| fixed(&package.workflow, id, config));
        let status = if ordered != "{}" {
            if fixed {
                return None;
            }
            "available"
        } else if fixed
            || (params.is_some()
                && candidate.config.is_none()
                && package.workflow == "single_backtest"
                && id.ends_with(":single_backtest:fixed"))
        {
            "fixed"
        } else {
            "unavailable"
        };
        if !query_matches(id, label, canonical, query)? {
            continue;
        }
        if count >= offset && rows.len() < size {
            let mut row = vec![
                ("candidate_id", serde_json::to_string(id).ok()?),
                ("label", serde_json::to_string(label).ok()?),
                ("parameters", ordered.to_owned()),
                ("parameter_status", serde_json::to_string(status).ok()?),
            ];
            if !candidate.indicators.is_empty() {
                row.push((
                    "strategy_logic",
                    format!("[{}]", candidate.indicators.join(",")),
                ));
            }
            rows.push(object(row)?);
        }
        count += 1;
    }
    let output = object([
        ("rows", format!("[{}]", rows.join(","))),
        ("page", page.to_string()),
        ("page_size", size.to_string()),
        ("total_rows", count.to_string()),
    ])?;
    (fits_ascii_json(&decode(output.as_bytes())?, 512 * 1024) && unchanged(root, &evidence))
        .then_some(output)
}

fn fixed(workflow: &str, id: &str, config: &Value) -> bool {
    workflow == "single_backtest"
        && config["platform"]["workflow_id"] == workflow
        && config["parameter_domains"] == json!({})
        && id.ends_with(":single_backtest:fixed")
}

fn set_params(candidate: &mut Candidate, raw: &str) -> Option<()> {
    let ordered = compact(raw)?;
    let value = decode(ordered.as_bytes())?;
    value.as_object()?;
    let mut canonical = String::new();
    python_json(&value, &mut canonical)?;
    if let Some((_, old)) = &candidate.parameters {
        if old != &canonical {
            return None;
        }
    }
    candidate.parameters = Some((ordered, canonical));
    Some(())
}

fn query_matches(id: &str, label: &str, params: &str, query: &str) -> Option<bool> {
    let word_separator = |ch: char| !ch.is_ascii_alphanumeric() && ch != '_';
    let query = query.to_ascii_lowercase();
    let tokens: Vec<_> = query
        .split(word_separator)
        .filter(|token| !token.is_empty())
        .collect();
    if tokens.is_empty() {
        return Some(true);
    }
    let parsed = decode(params.as_bytes())?;
    // Composite Python repr and Unicode NFKC/casefold belong to the worker.
    if !id.is_ascii()
        || !label.is_ascii()
        || !params.is_ascii()
        || parsed
            .as_object()?
            .values()
            .any(|v| v.is_object() || v.is_array())
    {
        return None;
    }
    let mut values = Vec::new();
    for value in parsed.as_object()?.values() {
        values.push(match value {
            Value::String(value) => value.clone(),
            Value::Null => "None".into(),
            Value::Bool(value) => {
                if *value {
                    "True".into()
                } else {
                    "False".into()
                }
            }
            _ => {
                let mut output = String::new();
                python_json(value, &mut output)?;
                output
            }
        });
    }
    let haystack = format!("{id} {label} {params} {}", values.join(" ")).to_ascii_lowercase();
    Some(tokens.iter().all(|token| {
        haystack
            .split(word_separator)
            .any(|word| word.contains(token))
    }))
}

fn indicators(config: &[(String, &RawValue)]) -> Option<Vec<String>> {
    let Some((_, computed)) = config.iter().find(|(key, _)| key == "computed_fields") else {
        return Some(Vec::new());
    };
    let Ok(values) = serde_json::from_str::<Vec<&RawValue>>(computed.get()) else {
        return Some(Vec::new());
    };
    let mut result = Vec::new();
    for field in values {
        if !field.get().starts_with('{') {
            continue;
        }
        let properties = fields(field.get())?;
        let Some((_, name)) = properties.iter().find(|(key, _)| key == "name") else {
            continue;
        };
        let name: String = serde_json::from_str(name.get()).ok()?;
        if name.is_empty() {
            continue;
        }
        let detail = render_object(
            properties
                .into_iter()
                .filter(|(key, _)| key != "name")
                .collect(),
        )?;
        result.push(object([
            ("kind", "\"Indicator\"".into()),
            ("label", serde_json::to_string(&name).ok()?),
            ("detail", serde_json::to_string(&detail).ok()?),
        ])?);
    }
    Some(result)
}

fn render_object(properties: Vec<(String, &RawValue)>) -> Option<String> {
    if let [(key, value)] = properties.as_slice() {
        if key == "param_ref" {
            let name: String = serde_json::from_str(value.get()).ok()?;
            return Some(format!("parameter {name}"));
        }
    }
    let mut result = Vec::new();
    for (key, value) in properties {
        if key == "weights" && value.get().starts_with('{') {
            return None;
        }
        result.push(format!(
            "{}: {}",
            key.replace('_', " "),
            render(value.get())?
        ));
    }
    Some(result.join("; "))
}

fn render(raw: &str) -> Option<String> {
    match raw.as_bytes().first()? {
        b'{' => render_object(fields(raw)?),
        b'[' => Some(
            serde_json::from_str::<Vec<&RawValue>>(raw)
                .ok()?
                .into_iter()
                .map(|value| render(value.get()))
                .collect::<Option<Vec<_>>>()?
                .join(", "),
        ),
        _ => Some(match decode(raw.as_bytes())? {
            Value::String(value) => value.replace('_', " "),
            Value::Bool(true) => "yes".into(),
            Value::Bool(false) => "no".into(),
            Value::Null => "None".into(),
            _ => compact(raw)?,
        }),
    }
}
