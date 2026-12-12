//! Rolling folds over the prepared evaluation sessions, in timeline order.
use chrono::NaiveDate;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};

const EXAMPLES: &str = "backtester/contracts/strategy/examples";
const MAX_CONFIG_BYTES: u64 = 2 * 1024 * 1024;
const FIXED: &[&str] = &[
    "fixed",
    "manual",
    "manual_size",
    "input",
    "number",
    "numbers",
];
const RATIO: &[&str] = &["ratio", "manual_ratio", "ratios"];

fn lower(value: &Value, default: &str) -> String {
    value
        .as_str()
        .unwrap_or(default)
        .trim()
        .to_ascii_lowercase()
}

fn positive(value: &Value) -> Option<usize> {
    let result = match value {
        Value::Bool(value) => usize::from(*value),
        Value::String(value) => value.trim().parse().ok()?,
        Value::Number(value) => {
            let number = value.as_f64()?.trunc();
            if number < 0.0 || number >= usize::MAX as f64 {
                return None;
            }
            number as usize
        }
        _ => return None,
    };
    (result > 0).then_some(result)
}

fn ratio(value: &Value) -> Option<f64> {
    let result = value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())?;
    (result > 0.0 && result < 1.0).then_some(result)
}

fn size_mode(windowing: &Value) -> String {
    ["size_mode", "window_size_mode", "sizing"]
        .into_iter()
        .find_map(|key| windowing[key].as_str().filter(|text| !text.is_empty()))
        .unwrap_or_default()
        .trim()
        .to_ascii_lowercase()
}

pub fn validate(config: &Value) -> Result<&str, String> {
    if config["schema_version"] != "wfa_run" {
        return Err("Expected a canonical wfa_run config.".into());
    }
    let workflow = lower(&config["platform"]["workflow_id"], "");
    if !matches!(
        workflow.as_str(),
        "walk_forward_analysis" | "rolling_validation"
    ) {
        return Err("Invalid wfa_run platform.workflow_id.".into());
    }
    let reference = config["strategy_run_path"]
        .as_str()
        .unwrap_or_default()
        .trim();
    let normalized = reference.replace('\\', "/");
    if !normalized.to_ascii_lowercase().ends_with(".json")
        || normalized.contains([':', '\0'])
        || normalized.starts_with('/')
        || normalized.split('/').any(|part| part == "..")
        || config["strategy_config_path"]
            .as_str()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return Err("WFA requires a repo-relative strategy_run_path pointing to JSON.".into());
    }
    let windowing = &config["windowing"];
    let mode = size_mode(windowing);
    if !matches!(lower(&windowing["mode"], "rolling").as_str(), "rolling" | "anchored") {
        return Err("WFA windowing mode must be rolling or anchored.".into());
    }
    if !mode.is_empty()
        && !matches!(mode.as_str(), "auto" | "adaptive")
        && !FIXED.contains(&mode.as_str())
        && !RATIO.contains(&mode.as_str())
    {
        return Err("Unsupported WFA size mode.".into());
    }
    if FIXED.contains(&mode.as_str())
        && ["train_size", "test_size"]
            .iter()
            .any(|key| positive(&windowing[key]).is_none())
    {
        return Err("manual_size requires positive train_size and test_size".into());
    }
    if RATIO.contains(&mode.as_str())
        && !ratio(&windowing["train_ratio"])
            .zip(ratio(&windowing["test_ratio"]))
            .is_some_and(|(train, test)| train + test <= 1.0)
    {
        return Err("manual_ratio requires valid train_ratio and test_ratio".into());
    }
    if [
        "max_drawdown_floor",
        "min_profit_factor",
        "min_win_rate",
        "min_trade_count",
    ]
    .iter()
    .any(|key| !config["acceptance"][key].is_null())
    {
        return Err("Unsupported unified WFA acceptance gate.".into());
    }
    let optimizer = &config["optimizer"];
    if lower(optimizer.get("type").unwrap_or(&json!("grid")), "") != "grid" {
        return Err("WFA optimizer type must be grid.".into());
    }
    let default_objective = json!("sharpe");
    let objectives = optimizer
        .get("objectives")
        .or_else(|| config.get("objectives"))
        .unwrap_or(&default_objective);
    let choices = match objectives {
        Value::Array(choices) => choices.as_slice(),
        Value::String(_) => std::slice::from_ref(objectives),
        _ => return Err("Invalid WFA objectives.".into()),
    };
    let choices: Vec<_> = choices.iter().map(|item| lower(item, "")).collect();
    if choices.is_empty()
        || choices
            .iter()
            .any(|choice| !matches!(choice.as_str(), "sharpe" | "calmar" | "total_return"))
        || (!optimizer["primary_objective"].is_null()
            && !choices.contains(&lower(&optimizer["primary_objective"], "")))
    {
        return Err("Invalid WFA objectives or primary objective.".into());
    }
    if let Some(search) = config.get("allocation_search") {
        validate_search(search, &workflow)?;
    }
    Ok(reference)
}

fn validate_search(search: &Value, workflow: &str) -> Result<(), String> {
    let invalid = || "Invalid WFA allocation_search.".to_owned();
    let target = search["target"].as_str().unwrap_or_default();
    let object = search.as_object().ok_or_else(invalid)?;
    if workflow != "walk_forward_analysis"
        || object
            .keys()
            .any(|key| !matches!(key.as_str(), "target" | "action_index" | "candidates"))
        || !match target {
            "allocation" => !object.contains_key("action_index"),
            "action" => search["action_index"].as_u64().is_some(),
            _ => false,
        }
    {
        return Err(invalid());
    }
    let rows = search["candidates"].as_array().ok_or_else(invalid)?;
    let mut ids = std::collections::HashSet::new();
    if rows.is_empty()
        || rows.iter().any(|row| {
            row.as_object().is_none_or(|object| object.len() != 2)
                || !row["id"]
                    .as_str()
                    .is_some_and(|id| !id.trim().is_empty() && ids.insert(id.trim()))
                || !row["weights"].as_object().is_some_and(|weights| {
                    !weights.is_empty() && weights.values().all(Value::is_number)
                })
        })
    {
        return Err(invalid());
    }
    Ok(())
}

pub(crate) fn read_config_bytes(path: &Path) -> Result<Vec<u8>, String> {
    use std::io::Read;
    let file = std::fs::File::open(path).map_err(|error| error.to_string())?;
    if !file
        .metadata()
        .map_err(|error| error.to_string())?
        .is_file()
    {
        return Err("Expected a WFA or strategy JSON file.".into());
    }
    let mut data = Vec::new();
    file.take(MAX_CONFIG_BYTES + 1)
        .read_to_end(&mut data)
        .map_err(|error| error.to_string())?;
    if data.len() as u64 > MAX_CONFIG_BYTES {
        return Err("WFA JSON file exceeds the read budget.".into());
    }
    Ok(data)
}

fn read_config(path: &Path) -> Result<Value, String> {
    let data = read_config_bytes(path)?;
    serde_json::from_slice(data.strip_prefix(b"\xEF\xBB\xBF").unwrap_or(&data))
        .map_err(|error| error.to_string())
}

pub(crate) fn strategy_source(
    root: &Path,
    wrapper: &Path,
    reference: &str,
) -> Result<PathBuf, String> {
    let normalized = reference.replace('\\', "/");
    let relative = Path::new(&normalized);
    let examples = root.join(EXAMPLES);
    let name = relative
        .file_name()
        .ok_or("Missing WFA strategy filename.")?;
    let builtin = wrapper.parent() == Some(examples.as_path())
        && wrapper
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with("wfa-run-"));
    let path = if builtin && relative.parent() == Some(Path::new("workspace/runs")) {
        examples.join(name)
    } else if builtin {
        let parent = relative
            .parent()
            .and_then(Path::to_str)
            .unwrap_or_default()
            .replace('\\', "/");
        if parent != EXAMPLES && parent != format!("{EXAMPLES}/wfa-support") {
            return Err("Builtin WFA references a non-authoritative strategy.".into());
        }
        root.join(relative)
    } else if relative.components().count() == 1 {
        wrapper
            .parent()
            .ok_or("Missing WFA wrapper directory.")?
            .join(relative)
    } else {
        root.join(relative)
    };
    let resolved = path.canonicalize().map_err(|error| error.to_string())?;
    if !resolved.starts_with(root) || !resolved.is_file() || (builtin && path != resolved) {
        return Err("Referenced strategy_run escaped its authoritative location.".into());
    }
    Ok(resolved)
}

pub(crate) fn strategy_lookback(strategy: &Value) -> usize {
    fn visit(value: &Value, hint: &str, domains: &Value) -> usize {
        if value["op"] == "indicator.formula" {
            return value["expression"].as_str().and_then(|expression| {
                crate::formula_indicator::lookback(expression, |name| {
                    let Some(domain) = domains.get(name) else {
                        return value["params"][name].as_f64();
                    };
                    let (_, values) = crate::strategy_compiler::axis(domain).ok()?;
                    values.iter().filter_map(Value::as_f64).reduce(f64::max)
                })
            }).unwrap_or(0);
        }
        let hint_lower = hint.to_ascii_lowercase();
        let lookback = ["period", "window", "lookback", "sma", "ema", "ma"]
            .iter()
            .any(|token| hint_lower.contains(token));
        match value {
            Value::Object(object)
                if lookback && object.len() == 1 && object.contains_key("param_ref") =>
            {
                let Some(name) = value["param_ref"].as_str() else {
                    return 0;
                };
                let domain = &domains[name];
                if let Some(values) = domain.as_array().or_else(|| domain["values"].as_array()) {
                    values.iter().filter_map(positive).max().unwrap_or(0)
                } else if domain["type"] == "range" {
                    positive(&domain["start"])
                        .max(positive(&domain["end"]))
                        .unwrap_or(0)
                } else {
                    0
                }
            }
            Value::Object(object) => object
                .iter()
                .map(|(key, item)| visit(item, key, domains))
                .max()
                .unwrap_or(0),
            Value::Array(items) => items
                .iter()
                .map(|item| visit(item, hint, domains))
                .max()
                .unwrap_or(0),
            _ if lookback => positive(value).unwrap_or(0),
            _ => 0,
        }
    }
    ["computed_fields", "indicators", "features"]
        .iter()
        .map(|key| visit(&strategy[key], "", &strategy["parameter_domains"]))
        .max()
        .unwrap_or(0)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Timeline {
    pub session_labels: Vec<String>,
    // Prepared decision-bar counts, one per evaluation session. Daily and
    // coarser decision streams use one bar for each session.
    pub decision_bar_counts: Option<Vec<usize>>,
}

pub fn plan(root: &Path, wrapper: &Path, timeline: Timeline) -> Result<Value, String> {
    let root = root.canonicalize().map_err(|error| error.to_string())?;
    let wrapper = root
        .join(wrapper)
        .canonicalize()
        .map_err(|error| error.to_string())?;
    if !wrapper.starts_with(&root) {
        return Err("WFA wrapper escaped the repository.".into());
    }
    let config = read_config(&wrapper)?;
    let reference = validate(&config)?;
    let path = strategy_source(&root, &wrapper, reference)?;
    let raw_strategy = read_config(&path)?;
    let strategy = match crate::strategy_compiler::compile_in(
        &serde_json::to_vec(&raw_strategy).map_err(|error| error.to_string())?,
        false,
        &root,
    ) {
        Ok(mut compiled) => compiled["normalized_config"].take(),
        Err(crate::strategy_compiler::CompileError::UnsupportedExtension(_)) => raw_strategy,
        Err(error) => return Err(error.to_string()),
    };
    let mut planned = plan_sessions(&config, &strategy, timeline)?;
    planned["strategy_run_path"] = json!(reference);
    planned["resolved_strategy_run_path"] = json!(path
        .strip_prefix(root)
        .map_err(|error| error.to_string())?
        .to_string_lossy()
        .replace('\\', "/"));
    Ok(planned)
}

pub(crate) fn plan_sessions(
    config: &Value,
    strategy: &Value,
    timeline: Timeline,
) -> Result<Value, String> {
    let labels = &timeline.session_labels;
    if labels.is_empty()
        || labels.len() > 250_000
        || labels.windows(2).any(|pair| pair[0] >= pair[1])
        || labels.iter().any(|label| {
            !NaiveDate::parse_from_str(label, "%Y-%m-%d")
                .is_ok_and(|date| date.format("%Y-%m-%d").to_string() == *label)
        })
        || timeline
            .decision_bar_counts
            .as_ref()
            .is_some_and(|counts| counts.len() != labels.len())
    {
        return Err(
            "WFA needs ordered canonical evaluation sessions and aligned decision counts.".into(),
        );
    }
    let lookback = strategy_lookback(&strategy).saturating_mul(2);
    let data = &strategy["data"];
    let stream_id = &data["stream_binding"]["decision_stream_id"];
    let decision = data["bar_time"]["streams"]
        .as_array()
        .and_then(|streams| {
            streams
                .iter()
                .find(|stream| &stream["stream_id"] == stream_id)
        })
        .ok_or("WFA typed decision stream is missing.")?;
    let intraday = matches!(
        decision["bar_spec"]["unit"].as_str(),
        Some("minute" | "hour")
    );
    let minimum = if intraday && lookback > 0 {
        timeline
            .decision_bar_counts
            .as_ref()
            .ok_or("WFA intraday planning requires prepared decision-bar counts.")?
            .iter()
            .scan(0usize, |sum, count| {
                *sum = sum.saturating_add(*count);
                Some(*sum)
            })
            .position(|count| count >= lookback)
            .map(|index| index + 1)
    } else {
        Some(lookback)
    };
    let (train, test, step) = sizes(&config["windowing"], labels.len(), minimum)?;
    let anchored = lower(&config["windowing"]["mode"], "rolling") == "anchored";
    let width = train.saturating_add(test);
    let windows: Vec<_> = if width <= labels.len() {
        (0..=labels.len() - width)
            .step_by(step)
            .map(|start| {
                json!({
                    "train_start": labels[if anchored { 0 } else { start }],
                    "train_end": labels[start + train - 1],
                    "test_start": labels[start + train],
                    "test_end": labels[start + width - 1],
                })
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(json!({
        "fold_count": windows.len(),
        "train_size": train, "test_size": test, "step_size": step,
        "windows": windows,
    }))
}

fn sizes(
    windowing: &Value,
    total: usize,
    minimum: Option<usize>,
) -> Result<(usize, usize, usize), String> {
    let mode = size_mode(windowing);
    let fixed = positive(&windowing["train_size"]).zip(positive(&windowing["test_size"]));
    let train_ratio = ratio(&windowing["train_ratio"]);
    let test_ratio = ratio(&windowing["test_ratio"]);
    let ratios = train_ratio.zip(test_ratio);
    let step_input = positive(&windowing["step_size"]);
    let manual = if FIXED.contains(&mode.as_str()) || (mode.is_empty() && fixed.is_some()) {
        fixed
    } else if RATIO.contains(&mode.as_str()) || mode.is_empty() {
        ratios
            .filter(|(train, test)| train + test <= 1.0)
            .map(|(train, test)| {
                let size = |ratio: f64| ((total as f64 * ratio).round_ties_even() as usize).max(1);
                (size(train), size(test))
            })
    } else {
        None
    };
    if let Some((train, test)) = manual {
        if train.saturating_add(test) > total {
            return Err(format!("insufficient history for manual window: train_size={train}, test_size={test}, available={total}"));
        }
        return Ok((train, test, step_input.unwrap_or(test)));
    }
    let target = positive(&windowing["target_window_count"]).unwrap_or(10);
    let factor = (train_ratio.unwrap_or(0.6) / test_ratio.unwrap_or(0.2).max(1e-9)).max(1.0);
    // Python float floor division uses fmod to correct values near an integer.
    let divisor = (target as f64 + factor).max(2.0);
    let observations = total as f64;
    let quotient = ((observations - observations % divisor) / divisor).round();
    let mut test = (quotient as usize).max(1);
    let mut train = ((test as f64 * factor).round_ties_even() as usize).max(test);
    if let Some(minimum) = minimum.map(|min| min.max(test)) {
        if train < minimum && minimum.saturating_add(test) <= total {
            train = minimum;
        }
    }
    let mut step = step_input.unwrap_or(test);
    if train.saturating_add(test) > total && total >= 2 {
        test = test.min(total / 4).max(1);
        train = total - test;
        step = step.min(test);
    }
    Ok((train, test, step))
}
