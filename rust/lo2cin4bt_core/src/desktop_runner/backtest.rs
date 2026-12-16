//! Admission and execution for the desktop backtest pipeline.

use std::collections::BTreeMap;
use std::path::PathBuf;

use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};

use crate::candidate_identity::canonical_parameter_suffix;
use crate::engine_request::EngineRequestV2;
use crate::strategy_compiler::{self, AdmissionIntent, CompileError};

pub(super) mod ingress;
pub(super) mod publication;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Submission {
    pub(super) admission: crate::strategy_sources::Admission,
    pub(super) content: String,
    pub(super) repo_root: PathBuf,
    pub(super) product_root: Option<PathBuf>,
    pub(super) run_id: String,
    pub(super) config_path: PathBuf,
    pub(super) config_filename: String,
    pub(super) server_session_id: String,
    pub(super) owner_pid: u32,
    pub(super) owner_process_started_at: Option<f64>,
}

impl Submission {
    pub(super) fn verify_compilation(&self, compiled: &Value) -> Result<(), String> {
        if compiled["formula_sources"] != json!(self.admission.formulas) {
            return Err("frozen_formula_mismatch: compiled definitions differ from admission".into());
        }
        Ok(())
    }

    // Check the original byte streams, independently of the materialized requests.
    pub(super) fn verify_sources(&self, wrapper: Option<&std::path::Path>) -> Result<(), String> {
        use crate::strategy_sources::digest;
        let original = wrapper.unwrap_or(&self.config_path);
        let mismatch = if wrapper.is_some() { "wfa_frozen_config_mismatch" } else { "frozen_config_mismatch" };
        let bytes = std::fs::File::open(original).and_then(|file| {
            use std::io::Read;
            let mut bytes=Vec::new();
            file.take(self.content.len() as u64 + 1).read_to_end(&mut bytes)?;
            Ok(bytes)
        }).map_err(|_| mismatch)?;
        let strategy = wrapper.map(|_| crate::wfa_planner::read_config_bytes(&self.config_path)).transpose().map_err(|_| mismatch)?;
        let observed=crate::strategy_sources::Admission::new(&bytes,strategy.as_deref(),Default::default());
        if bytes != self.content.as_bytes() || observed.config_sha256 != self.admission.config_sha256
            || observed.strategy_sha256 != self.admission.strategy_sha256 {
            return Err(mismatch.into());
        }
        for (name, expected) in &self.admission.formulas {
            let bytes = strategy_compiler::formula::definition_bytes(&self.repo_root, name)
                .map_err(|_| format!("frozen_formula_mismatch: {name}"))?;
            if digest(&bytes) != *expected {
                return Err(format!("frozen_formula_mismatch: {name}"));
            }
        }
        Ok(())
    }

    pub(super) fn product_root(&self) -> Result<PathBuf, String> {
        self.product_root.as_ref().unwrap_or(&self.repo_root)
            .canonicalize().map_err(|error| error.to_string())
    }

    pub(super) fn contains_config(&self, repo: &std::path::Path, config: &std::path::Path) -> Result<bool, String> {
        Ok(config.starts_with(repo) || config.parent() == Some(
            self.product_root()?.join("backtester/contracts/strategy/examples").as_path()
        ))
    }
}

pub(super) fn rejected(code: &str, reason: impl AsRef<str>) -> Value {
    json!({"status":"rejected", "code":code, "reason":reason.as_ref()})
}

fn application_boundary(raw: &Value) -> Option<Value> {
    if raw["schema_version"] != "strategy_run" {
        return Some(rejected(
            "legacy_config",
            "Use a strategy_run configuration in Pure Rust v2.5.1.",
        ));
    }
    let data = &raw["data"];
    let perpetual = data["provider"] == "binance"
        && raw["simulation"]["perpetual_execution_config"].is_object();
    let cash = raw["simulation"]["cash_quantity_capability"].is_object();
    let provider = data["provider"]
        .as_str()
        .or_else(|| data["source"].as_str());
    let registry = crate::provider_authority::active();
    if !provider.is_some_and(|id| registry.connectors.contains_key(id)
        || registry.file_route_selectors.iter().any(|selector| selector == id)) {
        return Some(rejected(
            "provider_contract",
            "The configured data source has no verified desktop ingress",
        ));
    }
    if !matches!(
        raw["platform"]["workflow_id"].as_str(),
        Some("single_backtest" | "parameter_matrix")
    ) {
        return Some(rejected(
            "workflow_contract",
            "The native desktop backtest operation requires a single backtest or parameter matrix",
        ));
    }
    if raw["combo_limits"].get("allocation_search").is_some()
        || !perpetual
            && !cash
            && ((!matches!(provider, Some("futu" | "ibkr")) && data["benchmark"].is_object())
                || data["tradable_benchmark"].is_object())
        || raw["benchmark"].is_object()
        || raw["metricstracker"]["enable_metrics_analysis"] == false
    {
        return Some(rejected(
            "workflow_extension",
            "The requested analysis or search is outside this native backtest contract",
        ));
    }
    None
}

// Validate the benchmark against the compiler's single-instrument account.
// Invalid account shapes must retain the more specific compiler diagnostic.
fn perpetual_benchmark_boundary(raw: &Value) -> Option<Value> {
    let data = &raw["data"];
    if !data["tradable_benchmark"].is_null() {
        let benchmark = &data["tradable_benchmark"];
        let weights = benchmark["weights"].as_object();
        let symbols = raw["universe"]["symbols"].as_array();
        let supported = symbols.is_some_and(|symbols| {
            symbols.len() == 1
                && symbols[0].as_str().is_some_and(|symbol| {
                    weights.is_some_and(|weights| {
                        weights.len() == 1
                            && weights.get(symbol).and_then(Value::as_f64) == Some(1.0)
                    })
                })
        });
        if !supported
            || benchmark["kind"] != "buy_and_hold"
            || benchmark["execution_policy"] != "first_eligible_open.v1"
        {
            return Some(rejected(
                "benchmark_contract",
                "The configured perpetual benchmark is outside the native account contract",
            ));
        }
    }
    None
}

fn prepared_plan(request: &Value, intent: AdmissionIntent) -> Result<Value, crate::preflight::Diagnostic> {
    crate::preflight::command(
        false,
        json!({"request":request, "rules_version":crate::preflight::RULES_VERSION,
            "options":{"admission_intent":intent}}),
        &|| false,
    )
}

fn sidecar_boundary(plan: &Value, request: &Value) -> Option<Value> {
    let perpetual = binance_perpetual(request);
    let data = &request["data_requirements"];
    let provider = data["provider"].as_str();
    let cash = request["simulation"]["cash_quantity_capability"].is_object()
        && matches!(provider, Some("yfinance" | "coinbase" | "binance"));
    let references = data["external_features"].as_array();
    let native_references = if perpetual {
        ingress::binance_benchmark(request).is_some()
    } else {
        (cash || matches!(provider, Some("futu" | "ibkr"))) && references.is_some_and(|features| {
            features.iter().all(|feature| {
                if provider == Some("yfinance") && feature["source"]["kind"] == "local_file" {
                    return feature["calendar_id"] == data["bar_time"]["session_model"]["calendar_id"]
                        && feature["calendar_id"] == "XNYS"
                        && feature["availability"]["model"] == "explicit_column"
                        && feature["bar_spec"]["unit"] == "day"
                        && feature["bar_spec"]["step"] == 1
                        && feature["source"]["path"].as_str().is_some_and(|s|
                            super::market_data_ingress::dataset_path(s).is_ok());
                }
                feature["source"]["kind"] == "provider_bars"
                    && feature["source"]["provider_id"] == data["provider"]
                    && (matches!(provider, Some("futu" | "ibkr"))
                        || (feature["bar_spec"]["unit"] == "day" && feature["bar_spec"]["step"] == 1))
            })
        })
    };
    plan["required_evidence"]
        .as_array()?
        .iter()
        .find_map(|item| {
            let role = item.as_str()?;
            match role {
                "execution_rows" | "session_windows" => None,
                "execution_stream.account_inputs" if perpetual => None,
                "cash_execution_evidence" if cash => None,
                "stock_basis_action_evidence" if cash && provider == Some("yfinance") => None,
                "eligibility_mapping" if native_references => None,
                _ if native_references
                    && references.is_some_and(|features| {
                        features.iter().any(|feature| {
                            role.strip_prefix("reference_rows.") == feature["feature_id"].as_str()
                        })
                    }) =>
                {
                    None
                }
                _ => Some(rejected(
                    "unsupported_sidecar",
                    format!("Desktop ingress cannot produce {role} for this request"),
                )),
            }
        })
}

pub(super) fn binance_perpetual(request: &Value) -> bool {
    request["data_requirements"]["provider"] == "binance"
        && request["data_requirements"]["provider_config"]["provider_options"]["market_type"]
            == "usdt_perpetual"
        && request["simulation"]["perpetual_execution_spec"].is_object()
}

fn candidate_parameters(
    compiled: &Value,
    content: &[u8],
) -> Result<Vec<BTreeMap<String, Value>>, String> {
    let config = &compiled["normalized_config"];
    let resolved: BTreeMap<_, _> = config["resolved_params"]
        .as_object()
        .map(|row| row.clone().into_iter().collect())
        .unwrap_or_default();
    if compiled["workflow_id"] != "parameter_matrix" || !resolved.is_empty() {
        return Ok(vec![resolved]);
    }
    if let Some(selection) = config["combo_limits"]["execution_selection"].as_array() {
        return selection
            .iter()
            .cloned()
            .map(|row| serde_json::from_value(row).map_err(|error| error.to_string()))
            .collect();
    }
    let domains = config["parameter_domains"]
        .as_object()
        .ok_or("Missing parameter domains")?;
    if !domains.is_empty() {
        return parameter_grid(domains, content, 65_536);
    }
    Ok(vec![resolved])
}

#[derive(Deserialize)]
struct DomainOrder {
    #[serde(default, deserialize_with = "domain_names")]
    parameter_domains: Vec<String>,
}

fn domain_order(bytes: &[u8]) -> Result<Vec<String>, String> {
    let order: DomainOrder =
        serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes))
            .map_err(|error| error.to_string())?;
    Ok(order.parameter_domains)
}

fn domain_names<'de, D: Deserializer<'de>>(de: D) -> Result<Vec<String>, D::Error> {
    struct Names;
    impl<'de> Visitor<'de> for Names {
        type Value = Vec<String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("ordered parameter domains")
        }

        fn visit_map<M: MapAccess<'de>>(self, mut entries: M) -> Result<Self::Value, M::Error> {
            let mut keys = Vec::new();
            while let Some((key, _)) = entries.next_entry::<String, IgnoredAny>()? {
                keys.push(key);
            }
            Ok(keys)
        }
    }
    de.deserialize_map(Names)
}

pub(super) fn parameter_grid(
    domains: &serde_json::Map<String, Value>,
    content: &[u8],
    limit: usize,
) -> Result<Vec<BTreeMap<String, Value>>, String> {
    let order = domain_order(content)?;
    if order.len() != domains.len()
        || order
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != domains.len()
    {
        return Err("Invalid declared parameter domain order".into());
    }
    let mut rows = vec![BTreeMap::new()];
    for name in order {
        let spec = domains
            .get(&name)
            .ok_or("Missing declared parameter axis")?;
        let (_, values) = strategy_compiler::axis(spec).map_err(|error| error.to_string())?;
        if values.is_empty() || rows.len().saturating_mul(values.len()) > limit {
            return Err("Parameter grid is empty or exceeds the native candidate limit".into());
        }
        rows = rows
            .into_iter()
            .flat_map(|row| {
                let name = &name;
                values.iter().map(move |value| {
                    let mut row = row.clone();
                    row.insert(name.clone(), value.clone());
                    row
                })
            })
            .collect();
    }
    Ok(rows)
}

pub(super) fn resolve_candidate(
    base: &Value,
    parameters: &BTreeMap<String, Value>,
) -> Result<Value, String> {
    let strategy = base["strategy"]["base_strategy_id"]
        .as_str()
        .ok_or("Missing base strategy identity")?;
    let workflow = base["workflow"]["workflow_id"]
        .as_str()
        .ok_or("Missing workflow identity")?;
    let suffix = canonical_parameter_suffix(parameters)?;
    let candidate = format!("{strategy}:{workflow}:{suffix}");
    let mut request = base.clone();
    request["request_id"] = json!(candidate);
    request["strategy"]["strategy_id"] = json!(candidate);
    request["workflow"]["resolved_parameters"] = json!(parameters);
    let simulation = &mut request["simulation"];
    if simulation.get("cash_quantity_capability").is_some() {
        request["workflow"]["run_scope"] = json!("single");
    } else if let Some(model) = simulation.get_mut("perpetual_execution_spec") {
        for key in ["execution_id", "candidate_id", "strategy_id"] {
            model["account"]["identity"][key] = json!(candidate);
        }
    }
    request.as_object_mut().unwrap().remove("request_hash");
    request["request_hash"] = json!(strategy_compiler::hash(&request, false));
    let typed: EngineRequestV2 =
        serde_json::from_value(request.clone()).map_err(|error| error.to_string())?;
    typed
        .validate_v3_preparation()
        .map_err(|error| error.to_string())?;
    Ok(request)
}

pub(crate) fn run(
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Value, String> {
    let intent = match (payload["repo_root"].as_str(), payload["content"].as_str()) {
        (Some(root), Some(content)) => AdmissionIntent::for_submission(std::path::Path::new(root), content),
        _ => AdmissionIntent::NewRun,
    };
    run_with_ingress(
        intent,
        payload,
        canceled,
        progress,
        &super::market_data_ingress::run,
    )
}

type IngressRunner<'a> =
    dyn Fn(Value, &dyn Fn() -> bool, &dyn Fn(Value)) -> Result<Value, String> + 'a;

/// Run the normal admission, sealing, simulation and publication pipeline with
/// a caller-provided Yahoo transport. Offline pins never construct a transport.
pub fn run_with_yahoo_transport<T: crate::yahoo_market_data_ingress::YahooChartTransport>(
    payload: Value,
    progress: &dyn Fn(Value),
    transport: impl Fn() -> T,
) -> Result<Value, String> {
    run_with_ingress(
        AdmissionIntent::NewRun,
        payload,
        &|| false,
        progress,
        &|plan, cancel, report| {
            super::market_data_ingress::run_with_yahoo_transport(plan, cancel, report, &mut transport())
        },
    )
}

pub(super) fn run_with_ingress(
    intent: AdmissionIntent,
    payload: Value,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    acquire: &IngressRunner<'_>,
) -> Result<Value, String> {
    if canceled() {
        return Err("Backtest canceled".into());
    }
    let content = payload["content"]
        .as_str()
        .ok_or("Missing strategy content")?
        .trim_start_matches('\u{feff}');
    let mut raw: Value = serde_json::from_str(content).map_err(|error| error.to_string())?;
    let root = payload["repo_root"].as_str().map(std::path::Path::new);
    if let (Some(repo),Some(path))=(root,payload["config_path"].as_str()) {
        ingress::normalize_inputs(repo,std::path::Path::new(path),&mut raw)?;
    }
    let compiled = match admit_strategy(raw, root, intent) {
        Ok(compiled) => compiled,
        Err(outcome) => {
            return Err(format!(
                "{}: {}",
                outcome["code"].as_str().unwrap_or("invalid_config"),
                outcome["reason"]
                    .as_str()
                    .unwrap_or("Native backtest admission failed")
            ))
        }
    };
    execute_admitted(payload, compiled, intent, canceled, progress, acquire)
}

/// One data-independent decision for the desktop compiler command, backtests
/// and WFA. Keep the native compiler diagnostic intact across the service boundary.
pub(crate) fn compile_submission(
    mut raw: Value,
    root: Option<&std::path::Path>,
    intent: AdmissionIntent,
) -> Result<Value, CompileError> {
    if let Some(outcome) = application_boundary(&raw) {
        return Err(CompileError::Desktop(outcome));
    }
    ingress::resolve_file_provider(&mut raw)
        .map_err(|reason| CompileError::Desktop(rejected("file_ingress_contract", reason)))?;
    let content = raw.to_string();
    let compiled = match root {
        Some(root) => strategy_compiler::compile_in(content.as_bytes(), intent, root),
        None => strategy_compiler::compile(content.as_bytes(), intent),
    }?;
    let request = &compiled["engine_request"];
    if let Some(outcome) = sidecar_boundary(&compiled["prepared_plan"], request) {
        return Err(CompileError::Desktop(outcome));
    }
    if request["simulation"]["perpetual_execution_spec"].is_object() {
        if !binance_perpetual(request) {
            return Err(CompileError::Desktop(rejected(
                "account_publication_contract",
                "The configured perpetual account is outside the native publication contract",
            )));
        }
        if let Some(outcome) = perpetual_benchmark_boundary(&raw) {
            return Err(CompileError::Desktop(outcome));
        }
    }
    Ok(compiled)
}

pub(super) fn admit_strategy(
    raw: Value,
    root: Option<&std::path::Path>,
    intent: AdmissionIntent,
) -> Result<Value, Value> {
    if intent == AdmissionIntent::HistoricalRead {
        return Err(rejected("read_only_plan", "Historical reads cannot authorize execution"));
    }
    compile_submission(raw, root, intent).map_err(|error| match error {
        CompileError::Desktop(outcome) => outcome,
        CompileError::UnsupportedExtension(op) => rejected(
            "unsupported_extension",
            format!("Retired indicator {op}. Use a Pure Rust Formula indicator."),
        ),
        _ => rejected("compiler_contract", error.to_string()),
    })
}

fn execute_admitted(
    payload: Value,
    compiled: Value,
    intent: AdmissionIntent,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
    acquire: &IngressRunner<'_>,
) -> Result<Value, String> {
    let request = &compiled["engine_request"];
    let parameters =
        match candidate_parameters(&compiled, payload["content"].as_str().unwrap().as_bytes()) {
            Ok(rows) if !rows.is_empty() => rows,
            Ok(_) => return Err("candidate_contract: Empty candidate set".into()),
            Err(reason) => return Err(format!("candidate_contract: {reason}")),
        };
    let mut candidates = Vec::with_capacity(parameters.len());
    let mut identities = std::collections::BTreeSet::new();
    for row in parameters {
        if canceled() {
            return Err("Backtest canceled".into());
        }
        let candidate = match resolve_candidate(request, &row) {
            Ok(candidate) => candidate,
            Err(reason) => return Err(format!("candidate_contract: {reason}")),
        };
        if !identities.insert(candidate["request_id"].as_str().unwrap().to_owned()) {
            return Err("candidate_contract: Duplicate candidate identity".into());
        }
        // Reuse the template only for an identical request. Parameter binding
        // can change required evidence, so every distinct candidate is checked.
        if candidate != *request {
            let plan = prepared_plan(&candidate, intent)
                .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;
            if let Some(outcome) = sidecar_boundary(&plan, &candidate) {
                return Err(format!(
                    "unsupported_sidecar: {}",
                    outcome["reason"].as_str().unwrap_or_default()
                ));
            }
            if plan["capability_summary"]["result_materialization"] != compiled["result_materialization"] {
                return Err("candidate_contract: inconsistent result materialization".into());
            }
        }
        candidates.push(candidate);
    }
    let submission: Submission =
        serde_json::from_value(payload).map_err(|error| error.to_string())?;
    submission.verify_compilation(&compiled)?;
    let ingress = match ingress::plan(&submission, &candidates[0]) {
        Ok(plan) => plan,
        Err(reason) => return Err(format!("ingress_contract: {reason}")),
    };
    publication::execute(
        &submission,
        &compiled,
        candidates,
        ingress,
        canceled,
        progress,
        acquire,
    )
}

#[cfg(test)]
mod tests;
