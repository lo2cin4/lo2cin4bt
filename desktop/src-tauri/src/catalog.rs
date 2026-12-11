//! Run Center catalogue projection. Keep this in sync with
//! app/runtime/registry_state.py and app/api/labels.py.

use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::LazyLock;
use std::time::{SystemTime, UNIX_EPOCH};

use chrono::{DateTime, Local};
use regex::Regex;
use serde_json::{json, Value};
use sha1::{Digest, Sha1};
use sha2::Sha256;

pub(crate) const BUILTINS: &[&str] = &[
    "strategy-run-btcusdt-binance-1m-sma-wide-matrix-example.json",
    "strategy-run-btcusdt-binance-1m-drop-2-5pct-hold-1-20-matrix-example.json",
    "strategy-run-btcusdt-binance-monthly-nth-weekday-same-session-matrix-example.json",
    "strategy-run-kospi-sndk-yfinance-daily-same-session-example.json",
    "strategy-run-qqq-tlt-gld-yfinance-monthly-hedge-overlay-example.json",
    "strategy-run-qqq-yfinance-daily-sma-cross-matrix-example.json",
    "strategy-run-spy-qqq-yfinance-monthly-pair-spread-example.json",
    "strategy-run-us-etf-yfinance-daily-selection-timing-momentum-sma-example.json",
    "strategy-run-us-sector-etf-yfinance-monthly-12-1-long-short-rotation-example.json",
    "strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json",
    "strategy-run-vti-avuv-vxus-sgol-dbmf-yfinance-yearly-rebalance-example.json",
];

static SORT_DATE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"20\d{6}").unwrap());
static DATE_PREFIX: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(20\d{2})-?(\d{2})-?(\d{2})").unwrap());
static UNSAFE_PART: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[^0-9A-Za-z._-]+").unwrap());
static DASHES: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"-{2,}").unwrap());
static LABEL_PREFIX: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^(?:backtest\s*\|\s*|workflow\s*\|\s*(?:wfa(?:\s*/\s*rolling validation)?|rolling validation)\s*\|\s*)").unwrap()
});
static WORDS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[a-z0-9]+").unwrap());

pub(crate) fn run_center_configs(root: &Path, product: &Path) -> io::Result<Value> {
    let root = display_path(root)?;
    let examples = display_path(product)?.join("backtester/contracts/strategy/examples");
    let workspace = root.join("workspace");
    let sidecar = workspace.join("config-visibility.json");
    let visibility = match fs::read(&sidecar) {
        Ok(bytes) => parse_visibility(&bytes).unwrap_or_else(|| {
            eprintln!("Invalid config visibility catalog; entries ignored");
            BTreeMap::new()
        }),
        Err(error) if error.kind() == io::ErrorKind::NotFound => BTreeMap::new(),
        Err(error) => {
            eprintln!("Unable to read config visibility catalog: {error}");
            BTreeMap::new()
        }
    };
    let show_hidden = std::env::var("LO2CIN4BT_SHOW_HIDDEN_CONFIGS")
        .is_ok_and(|value| matches!(value.trim(), "1" | "true" | "yes"));
    let list = |directory: &str, module: &str| -> io::Result<Vec<Value>> {
        let mut files = BTreeMap::new();
        let builtin_names = if module == "wfa" {
            json_names(&examples)?
                .into_iter()
                .filter(|name| name.starts_with("wfa-run-"))
                .collect()
        } else {
            BUILTINS
                .iter()
                .map(|name| (*name).to_owned())
                .collect::<Vec<_>>()
        };
        for name in builtin_names {
            let path = examples.join(&name);
            if path.is_file() && display_path(&path).is_ok_and(|resolved| resolved == path) {
                files.insert(name, (path, true));
            }
        }
        let custom = workspace.join(directory);
        let custom_files: Vec<_> = json_names(&custom)?
            .into_iter()
            .filter(|name| !files.contains_key(name))
            .map(|name| {
                let path = custom.join(&name);
                (name, (path, false))
            })
            .collect();
        let mut rows = Vec::new();
        for (name, (path, builtin)) in files.into_iter().chain(custom_files) {
            if name
                .trim_end_matches(".json")
                .to_lowercase()
                .contains("template")
            {
                continue;
            }
            let bytes = fs::read(&path)?;
            let text = std::str::from_utf8(without_bom(&bytes)).map_err(io::Error::other)?;
            let payload: Value = serde_json::from_str(text).map_err(io::Error::other)?;
            if !payload.is_object() {
                return Err(io::Error::other(format!(
                    "Config must contain a JSON object: {}",
                    path.display()
                )));
            }
            let sidecar_hidden = !builtin
                && visibility
                    .get(&format!("{directory}/{name}"))
                    .is_some_and(|hash| *hash == format!("{:x}", Sha256::digest(&bytes)));
            if !show_hidden && (sidecar_hidden || hidden(&name, &payload)) {
                continue;
            }
            let metadata = fs::metadata(&path)?;
            #[cfg(unix)]
            let created = {
                use std::os::unix::fs::MetadataExt;
                metadata.ctime() as f64 + metadata.ctime_nsec() as f64 / 1e9
            };
            #[cfg(not(unix))]
            let created = timestamp(metadata.created()?);
            let modified = timestamp(metadata.modified()?);
            let value = display_path(&path)?;
            let hash = format!("{:x}", Sha1::digest(text.as_bytes()));
            let config = Config {
                name: &name,
                value: &value,
                module,
                builtin,
                created,
                modified,
                hash: &hash[..6],
            };
            rows.push(config.project(payload));
        }
        rows.sort_by(|a, b| {
            let key = |item: &Value| {
                SORT_DATE
                    .find(string(&item["display_label"]))
                    .map_or(0, |date| date.as_str().parse::<u32>().unwrap_or(0))
            };
            key(b)
                .cmp(&key(a))
                .then_with(|| {
                    b["config_mtime"]
                        .as_f64()
                        .unwrap_or_default()
                        .total_cmp(&a["config_mtime"].as_f64().unwrap_or_default())
                })
                .then_with(|| string(&b["display_label"]).cmp(string(&a["display_label"])))
        });
        Ok(rows)
    };
    Ok(json!({
        "autorunner": list("runs", "autorunner")?,
        "wfa": list("wfa", "wfa")?,
        "statanalyser": [],
    }))
}

fn json_names(directory: &Path) -> io::Result<Vec<String>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut names = Vec::new();
    for entry in entries {
        let name = entry?.file_name().to_string_lossy().into_owned();
        if name.ends_with(".json")
            || (cfg!(windows) && name.to_ascii_lowercase().ends_with(".json"))
        {
            names.push(name);
        }
    }
    Ok(names)
}

pub(crate) fn display_path(path: &Path) -> io::Result<std::path::PathBuf> {
    let path = path.canonicalize()?;
    #[cfg(windows)]
    if let Some(path) = path.to_str() {
        if let Some(unc) = path.strip_prefix(r"\\?\UNC\") {
            return Ok(format!(r"\\{unc}").into());
        }
        if let Some(local) = path.strip_prefix(r"\\?\") {
            return Ok(local.into());
        }
    }
    Ok(path)
}

fn without_bom(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes)
}

fn parse_visibility(bytes: &[u8]) -> Option<BTreeMap<String, String>> {
    let catalog: Value = serde_json::from_slice(without_bom(bytes)).ok()?;
    if catalog["schema_version"] != 1 {
        return None;
    }
    let mut paths = BTreeMap::new();
    for entry in catalog["internal_configs"].as_array()? {
        let path = entry["path"].as_str()?;
        let (directory, name) = path.split_once('/')?;
        let hash = entry["sha256"].as_str()?;
        let evidence = entry["evidence"].as_array()?;
        if !matches!(directory, "runs" | "wfa")
            || name.contains(['/', '\\'])
            || !name.ends_with(".json")
            || hash.len() != 64
            || !hash
                .bytes()
                .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
            || entry["visibility"] != "internal"
            || evidence.is_empty()
            || !evidence
                .iter()
                .all(|value| value.as_str().is_some_and(|value| !value.is_empty()))
            || paths.insert(path.to_owned(), hash.to_owned()).is_some()
        {
            return None;
        }
    }
    Some(paths)
}

fn hidden(name: &str, payload: &Value) -> bool {
    let platform = &payload["platform"];
    let visibility = lower(&platform["visibility"]);
    let label = lower(&platform["display_label"]);
    let name = name.to_lowercase();
    let universe = &payload["universe"];
    let policy = lower(&universe["universe_policy"]);
    let symbols: HashSet<_> = universe["symbols"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|symbol| truthy(symbol))
        .map(|symbol| string(symbol).to_uppercase())
        .collect();
    matches!(visibility.trim(), "hidden" | "internal" | "dev" | "fixture")
        || name.contains("sample")
        || name.contains("fixture")
        || label.contains("hidden from metrics selector")
        || matches!(policy.trim(), "static_sample" | "sample" | "fixture")
        || (!symbols.is_empty()
            && symbols
                .iter()
                .all(|symbol| matches!(symbol.as_str(), "AAA" | "BBB" | "CCC" | "ASSET")))
}

fn timestamp(time: SystemTime) -> f64 {
    let seconds = |d: std::time::Duration| d.as_secs() as f64 + f64::from(d.subsec_nanos()) / 1e9;
    match time.duration_since(UNIX_EPOCH) {
        Ok(duration) => seconds(duration),
        Err(error) => -seconds(error.duration()),
    }
}

fn string(value: &Value) -> &str {
    value.as_str().unwrap_or_default()
}

fn lower(value: &Value) -> String {
    string(value).to_lowercase()
}

fn truthy(value: &Value) -> bool {
    match value {
        Value::Null => false,
        Value::Bool(value) => *value,
        Value::Number(value) => value.as_f64() != Some(0.0),
        Value::String(value) => !value.is_empty(),
        Value::Array(value) => !value.is_empty(),
        Value::Object(value) => !value.is_empty(),
    }
}

fn safe_part(value: &str) -> String {
    let cleaned = UNSAFE_PART.replace_all(value.trim(), "-");
    let cleaned = DASHES.replace_all(&cleaned, "-");
    let cleaned = cleaned.trim_matches(['-', '_', '.']);
    if cleaned.is_empty() {
        "unknown".into()
    } else {
        cleaned.into()
    }
}

struct Config<'a> {
    name: &'a str,
    value: &'a Path,
    module: &'a str,
    builtin: bool,
    created: f64,
    modified: f64,
    hash: &'a str,
}

impl Config<'_> {
    fn project(&self, payload: Value) -> Value {
        let platform = &payload["platform"];
        let backtester = &payload["backtester"];
        let dataloader = &payload["dataloader"];
        let strategy_run = lower(&payload["schema_version"]).trim() == "strategy_run";
        let source_text = [
            self.name,
            string(&backtester["Backtest_id"]),
            string(&backtester["strategy_contract_path"]),
            string(&backtester["feature_contract_path"]),
            string(&dataloader["file_config"]["file_path"]),
        ]
        .join(" ")
        .to_lowercase();
        let date = DATE_PREFIX
            .captures(string(&platform["created_at"]).trim())
            .map(|parts| format!("{}{}{}", &parts[1], &parts[2], &parts[3]))
            .unwrap_or_else(|| {
                DateTime::from_timestamp(self.created.floor() as i64, 0)
                    .map(|time| time.with_timezone(&Local))
                    .unwrap_or_else(Local::now)
                    .format("%Y%m%d")
                    .to_string()
            });
        let date_display = format!("{}-{}-{}", &date[..4], &date[4..6], &date[6..]);
        let profile = if strategy_run {
            lower(&platform["strategy_profile_id"])
        } else {
            String::new()
        };
        let asset = asset(&payload, &source_text, strategy_run);
        let (factor, factor_display) = factor(&payload, &source_text, &profile, strategy_run);
        let (strategy, strategy_display) = strategy(&payload, &source_text, &profile, strategy_run);
        let workflow_id = lower(&platform["workflow_id"]);
        let (workflow, mode, mode_display) = if self.module == "wfa" {
            ("wfa", "windows", "Rolling Windows")
        } else {
            let (mode, display) = match (strategy_run, workflow_id.as_str()) {
                (true, "parameter_matrix") => ("matrix", "Parameter Matrix"),
                (true, "rolling_validation" | "walk_forward_analysis") => {
                    ("windows", "Rolling Windows")
                }
                (true, "single_backtest") => ("single", "Single Backtest"),
                _ if source_text.contains("sweep") || source_text.contains("matrix") => {
                    ("matrix", "Parameter Matrix")
                }
                _ if payload["wfa_config"]
                    .as_object()
                    .is_some_and(|config| !config.is_empty()) =>
                {
                    ("windows", "Rolling Windows")
                }
                _ => ("single", "Single Backtest"),
            };
            ("backtest", mode, display)
        };
        let run_type = lower(&platform["run_type"]);
        let raw_label = string(&platform["display_label"]).trim();
        let clean_label = LABEL_PREFIX.replace(raw_label, "");
        let mut label = if clean_label.is_empty() {
            format!("{asset} | {factor_display} | {mode_display}")
        } else {
            clean_label.into_owned()
        };
        if workflow_id.trim() == "rolling_validation"
            && !label.to_lowercase().contains("rolling validation")
        {
            label.push_str(" | Rolling Validation");
        }
        if !label.starts_with(&format!("{date_display} |")) {
            label = format!("{date_display} | {label}");
        }
        let concept = if strategy_run {
            concept(raw_label, &run_type, &lower(&payload["data"]["provider"]))
        } else {
            String::new()
        };
        let canonical = [workflow, &date, &asset, &factor, strategy, mode, self.hash]
            .map(safe_part)
            .join("_");
        let mut summary = json!({
            "source": dataloader.get("source").cloned().unwrap_or(json!("unknown")),
            "strategy_mode": backtester.get("strategy_mode").cloned().unwrap_or(json!("auto")),
            "has_strategy_contract": truthy(&backtester["strategy_contract_path"]),
        });
        let notes = &payload["metadata"]["notes"];
        if notes
            .as_array()
            .is_some_and(|notes| notes.iter().all(Value::is_string))
        {
            summary["notes"] = notes.clone();
        }
        json!({
            "label": self.name, "value": self.value, "module": self.module,
            "raw_config": payload, "config_hash": self.hash, "config_created_at": self.created,
            "config_mtime": self.modified, "summary": summary,
            "platform": payload.get("platform").cloned().unwrap_or(json!({})),
            "filename": self.name, "canonical_filename": format!("{canonical}.json"),
            "display_label": format!("{label} | #{}", self.hash),
            "badges": if self.builtin { vec!["Default"] } else { vec![] },
            "is_default": self.builtin, "metadata_complete": matches!(run_type.trim(), "production" | "test"),
            "catalog_kind": if self.builtin { "builtin" } else { "custom" },
            "identity": {
                "workflow": workflow, "date": date, "asset": asset, "factor_slug": factor,
                "factor_display": factor_display, "strategy_slug": strategy,
                "strategy_display": strategy_display, "concept_display": concept,
                "mode": mode, "short_id": self.hash,
            },
        })
    }
}

fn symbols(value: &Value) -> Option<String> {
    let list: Vec<_> = value
        .as_array()?
        .iter()
        .map(string)
        .filter(|s| !s.trim().is_empty())
        .map(|s| safe_part(&s.to_uppercase()))
        .collect();
    match list.len() {
        0 => None,
        1..=5 => Some(list.join("-")),
        count => Some(format!("{count}-ASSETS")),
    }
}

fn multi_asset(backtester: &Value) -> bool {
    lower(&backtester["strategy_mode"]) == "multi_asset_portfolio"
}

fn asset(payload: &Value, source: &str, strategy_run: bool) -> String {
    let loader = &payload["dataloader"];
    let backtester = &payload["backtester"];
    if strategy_run {
        if let Some(asset) = symbols(&payload["universe"]["symbols"]) {
            return asset;
        }
        let data = &payload["data"];
        if let Some(symbol) = ["symbol", "ticker", "asset"]
            .iter()
            .map(|key| &data[*key])
            .find(|v| truthy(v))
        {
            if !string(symbol).trim().is_empty() {
                return safe_part(&string(symbol).to_uppercase());
            }
        }
        if matches!(lower(&data["provider"]).as_str(), "file" | "csv" | "local") {
            return "DATASET".into();
        }
    }
    if lower(&loader["source"]) == "multi_asset" || multi_asset(backtester) {
        return symbols(&backtester["strategy_run_config"]["universe"]["symbols"])
            .or_else(|| symbols(&backtester["market_data"]["symbols"]))
            .unwrap_or_else(|| "MULTI".into());
    }
    for key in ["yfinance_config", "binance_config", "coinbase_config"] {
        let symbol = string(&loader[key]["symbol"]);
        if !symbol.trim().is_empty() {
            return safe_part(&symbol.to_uppercase());
        }
    }
    if lower(&loader["source"]) == "file" {
        return "DATASET".into();
    }
    for container in [loader, &loader["file_config"], backtester] {
        for key in [
            "symbol",
            "ticker",
            "asset",
            "instrument",
            "trading_instrument",
        ] {
            let symbol = string(&container[key]).to_uppercase();
            if !symbol.trim().is_empty() && !matches!(symbol.as_str(), "X" | "LOCAL" | "FILE") {
                return safe_part(&symbol);
            }
        }
    }
    WORDS
        .find_iter(source)
        .map(|word| word.as_str())
        .find(|word| {
            matches!(
                *word,
                "spy" | "qqq" | "btc" | "eth" | "aapl" | "msft" | "nvda"
            )
        })
        .unwrap_or("ASSET")
        .to_uppercase()
}

fn factor(payload: &Value, source: &str, profile: &str, strategy_run: bool) -> (String, String) {
    let allocation = lower(&payload["allocation"]["method"]);
    let native = match profile {
        "selection_timing_portfolio" => Some(("SELECTION", "Selection")),
        "calendar_event_portfolio" => Some(("CALENDAR", "Calendar")),
        "pair_spread_portfolio" => Some(("PAIR", "Pair")),
        "multi_leg_event_portfolio" => Some(("MULTI-LEG", "Multi-Leg")),
        _ if allocation == "calendar_event_overlay" => Some(("CALENDAR", "Calendar")),
        _ => {
            let fields = ["computed_fields", "indicators", "features"]
                .iter()
                .find_map(|key| payload[*key].as_array());
            let indicators = fields
                .into_iter()
                .flatten()
                .flat_map(|field| ["name", "op", "source"].map(|key| string(&field[key])))
                .collect::<Vec<_>>()
                .join(" ")
                .to_lowercase();
            if payload["factor_pipeline"]
                .as_object()
                .is_some_and(|pipeline| !pipeline.is_empty())
            {
                Some(("FACTOR", "Factor"))
            } else if indicators.contains("calendar") {
                Some(("CALENDAR", "Calendar"))
            } else if ["momentum", "sma", "price", "close", "return"]
                .iter()
                .any(|word| indicators.contains(word))
            {
                Some(("PRICE", "Price"))
            } else if matches!(
                allocation.as_str(),
                "fixed_weight" | "fixed_weights" | "target_weights"
            ) {
                Some(("ALLOCATION", "Allocation"))
            } else if lower(&payload["platform"]["strategy_mode_id"]) == "multi_asset_portfolio" {
                Some(("PORTFOLIO", "Portfolio"))
            } else {
                None
            }
        }
    };
    if let (true, Some((slug, display))) = (strategy_run, native) {
        return (slug.into(), display.into());
    }
    let backtester = &payload["backtester"];
    if multi_asset(backtester) {
        return ("PRICE".into(), "Price".into());
    }
    let predictor = string(&backtester["selected_predictor"]);
    let search = format!(
        "{} {predictor} {source}",
        string(&backtester["feature_contract_path"])
    )
    .to_lowercase();
    let parts: Vec<_> = [
        ("calendar", "CALENDAR", "Calendar"),
        ("breadth", "Breadth", "Breadth"),
        ("vix", "VIX", "VIX"),
        ("price", "PRICE", "Price"),
    ]
    .into_iter()
    .filter(|(token, _, _)| search.contains(token))
    .collect();
    if parts.is_empty() {
        return if predictor.eq_ignore_ascii_case("x") {
            ("PRICE".into(), "Price".into())
        } else {
            ("FACTOR".into(), "Factor".into())
        };
    }
    (
        parts
            .iter()
            .map(|part| part.1)
            .collect::<Vec<_>>()
            .join("-"),
        parts
            .iter()
            .map(|part| part.2)
            .collect::<Vec<_>>()
            .join(" + "),
    )
}

fn strategy(
    payload: &Value,
    source: &str,
    profile: &str,
    strategy_run: bool,
) -> (&'static str, &'static str) {
    if strategy_run {
        match profile {
            "selection_timing_portfolio" => return ("selection-timing", "Selection Timing"),
            "calendar_event_portfolio" => return ("calendar-event", "Calendar Event"),
            "pair_spread_portfolio" => return ("pair-spread", "Pair Spread"),
            "multi_leg_event_portfolio" => return ("multi-leg-event", "Multi-Leg Event"),
            _ => {}
        }
        let text = format!(
            "{} {}",
            lower(&payload["metadata"]["strategy_id"]),
            lower(&payload["platform"]["display_label"])
        );
        if lower(&payload["allocation"]["method"]) == "calendar_event_overlay" {
            return ("calendar-event-overlay", "Calendar Event Overlay");
        }
        if let Some(rotation) = rotation_strategy(&text) {
            return rotation;
        }
        if text.contains("calendar") {
            return if text.contains("overlay") {
                ("calendar-event-overlay", "Calendar Event Overlay")
            } else {
                ("calendar-event", "Calendar Event")
            };
        }
        if text.contains("ma_cross") || text.contains("ma-cross") {
            return ("ma-cross", "MA Cross");
        }
    }
    let backtester = &payload["backtester"];
    if multi_asset(backtester) {
        let id = string(&backtester["strategy_run_config"]["metadata"]["strategy_id"]);
        let id = if id.is_empty() {
            string(&backtester["Backtest_id"])
        } else {
            id
        };
        let text = format!("{} {source}", id.to_lowercase());
        return rotation_strategy(&text).unwrap_or(if text.contains("rotation") {
            ("rotation", "Rotation")
        } else {
            ("portfolio-selection", "Portfolio Selection")
        });
    }
    if source.contains("calendar") {
        ("calendar-event", "Calendar Event")
    } else if source.contains("ma-cross") || source.contains("macross") {
        ("ma-cross", "MA Cross")
    } else if source.contains("threshold") && source.contains("hold-reset") {
        ("threshold-hold-reset", "Threshold Hold Reset")
    } else if source.contains("hold-reset") {
        ("hold-reset", "Hold Reset")
    } else if source.contains("threshold") {
        ("threshold", "Threshold")
    } else {
        ("strategy", "Strategy")
    }
}

fn rotation_strategy(text: &str) -> Option<(&'static str, &'static str)> {
    if text.contains("fixed") && text.contains("rebalance") {
        Some(("fixed-allocation", "Fixed Allocation"))
    } else if text.contains("momentum") && text.contains("sma") {
        Some(("momentum-sma-rotation", "Momentum SMA Rotation"))
    } else {
        None
    }
}

fn concept(label: &str, run_type: &str, provider: &str) -> String {
    let normalized = match run_type.trim() {
        "smoke" | "latest" | "sweep" | "manual" => "test",
        other => other,
    };
    let run_words: Vec<_> = WORDS
        .find_iter(normalized)
        .map(|word| word.as_str())
        .collect();
    label
        .split('|')
        .map(str::trim)
        .filter(|part| {
            !part.is_empty()
                && !matches!(
                    part.to_lowercase().as_str(),
                    "backtest" | "workflow" | "wfa" | "rolling validation"
                )
        })
        .skip(1)
        .filter(|part| {
            let value = part.to_lowercase();
            let words: Vec<_> = WORDS.find_iter(&value).map(|word| word.as_str()).collect();
            ![
                provider.trim(),
                run_type.trim(),
                "example",
                "production",
                "test",
            ]
            .contains(&value.as_str())
                && (run_words.is_empty() || !words.ends_with(&run_words))
        })
        .collect::<Vec<_>>()
        .join(" | ")
}
