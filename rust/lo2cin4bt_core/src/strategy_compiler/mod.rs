//! Compile a public strategy document and admit the resulting request without market data.
mod normalize;
mod plan;
mod schema;
pub(crate) mod formula;
pub(crate) mod blocks;

pub use crate::strategy_sources::AdmissionIntent;
pub(crate) use plan::axis;


use chrono::{DateTime, NaiveDate, NaiveDateTime, SecondsFormat, Utc};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fmt::Write, sync::LazyLock};

const REGISTRY: &str = include_str!("../../../../app/contracts/generated/op-registry-v1.json");
pub(crate) static OPS: LazyLock<Value> =
    LazyLock::new(|| serde_json::from_str(REGISTRY).expect("operation registry"));
const CALENDAR_FIELDS: [&str; 3] = ["calendar", "asset_calendars", "calendar_overrides"];
static CALENDARS: LazyLock<Value> = LazyLock::new(|| {
    serde_json::from_str(include_str!(
        "../../../../runtime_contracts/calendar_registry.json"
    ))
    .expect("calendar registry")
});

#[derive(Debug, thiserror::Error)]
pub enum CompileError {
    #[error("{0}")]
    InvalidConfig(String),
    #[error("{}", .0["reason"].as_str().unwrap_or("Unsupported desktop request"))]
    Desktop(Value),
    #[error("This workflow was retired. Use single_backtest, parameter_matrix or a wfa_run wrapper.")]
    UnsupportedWorkflow,
    #[error("Indicator extension {0} was retired. Use a Pure Rust Formula indicator.")]
    UnsupportedExtension(String),
    #[error("{}: {}: {}", .0.code, .0.field_path, .0.message)]
    Preflight(crate::preflight::Diagnostic),
}

fn invalid(message: impl Into<String>) -> CompileError {
    CompileError::InvalidConfig(message.into())
}

pub fn compile(content: &[u8], admission_intent: AdmissionIntent) -> Result<Value, CompileError> {
    let root = std::env::current_dir().map_err(|err| invalid(err.to_string()))?;
    compile_in(content, admission_intent, &root)
}

pub(crate) fn compile_in(
    content: &[u8],
    admission_intent: AdmissionIntent,
    root: &std::path::Path,
) -> Result<Value, CompileError> {
    let content = content.strip_prefix(b"\xef\xbb\xbf").unwrap_or(content);
    let mut raw: Value = serde_json::from_slice(content).map_err(|e| invalid(e.to_string()))?;
    if raw["statanalyser"]["enabled"] == true
        || raw["statanalyser"]["enable_statistics_analysis"] == true
        || raw["platform"]["workflow_id"] == "statanalyser"
    {
        return Err(CompileError::UnsupportedWorkflow);
    }
    let block_plan = blocks::lower(&mut raw).map_err(invalid)?;
    let formula_sources = formula::normalize(&mut raw, root)?;
    let mut c = normalize::normalize(raw, admission_intent)?;
    let (mut plan_hash, profile, guard, axes) = plan::build(&c)?;
    if let Some(graph) = &block_plan {
        plan_hash = hash(&json!({"execution_plan":plan_hash,"strategy_blocks":graph["plan_sha256"]}), true);
    }
    if let Some(selection) = guard.get("execution_selection") {
        c["combo_limits"]["execution_selection"] = selection.clone();
    }
    let request = request(&c, &plan_hash, profile, guard, root)?;
    let plan = crate::preflight::command(
        false,
        json!({
            "request":request,"rules_version":crate::preflight::RULES_VERSION,
            "options":{"admission_intent":admission_intent}
        }),
        &|| false,
    )
    .map_err(CompileError::Preflight)?;
    let summary = &plan["capability_summary"];
    let mut response = json!({
        "valid":true,
        "strategy_id":request["strategy"]["strategy_id"],
        "workflow_id":summary["workflow_id"],"profile_id":summary["profile_id"],
        "result_materialization":summary["result_materialization"],
        "symbols":request["data_requirements"]["symbols"], "provider":request["data_requirements"]["provider"],
        "request_hash":request["request_hash"],"candidate_count":summary["candidate_count"],
        "parameter_grid_summary":axes,"capability_summary":summary,"engine_request":request,
        "formula_sources":formula_sources,"normalized_config":c
    });
    response["prepared_plan"] = plan;
    if let Some(graph) = block_plan {
        response["block_plan"] = graph;
    }
    Ok(response)
}

fn request(
    c: &Value,
    plan_hash: &str,
    profile: Value,
    guard: Value,
    root: &std::path::Path,
) -> Result<Value, CompileError> {
    let (p, d, sim) = (&c["platform"], &c["data"], &c["simulation"]);
    let workflow = text(&p["workflow_id"]);
    let scope = match workflow {
        "single_backtest" => "single",
        "parameter_matrix" => "matrix_batch",
        "walk_forward_analysis" => "validation_train_window",
        "rolling_validation" => "validation_test_window",
        _ => return Err(invalid("Unknown workflow_id")),
    };
    let id =
        crate::candidate_identity::validate_base_strategy_id(text(&c["metadata"]["strategy_id"]))
            .map_err(invalid)?;
    let candidate = format!(
        "{id}:{workflow}:{}",
        crate::candidate_identity::FIXED_PARAMETER_SUFFIX
    );
    let provider = d["provider"]
        .as_str()
        .or_else(|| d["source"].as_str())
        .unwrap_or("")
        .trim();
    let dates = [
        optional_text(&d["start_date"]),
        optional_text(&d["end_date"]),
    ];
    if dates.iter().all(Option::is_some) {
        if instant(dates[0].unwrap())? >= instant(dates[1].unwrap())? {
            return Err(invalid("data.start_date must precede data.end_date"));
        }
    } else if matches!(
        provider,
        "yfinance" | "binance" | "coinbase" | "futu" | "ibkr"
    ) {
        return Err(invalid(
            "external provider data requires explicit start_date and end_date",
        ));
    }
    let bar_time = &d["bar_time"];
    let binding = json!({"execution_stream_id":text(&d["stream_binding"]["execution_stream_id"]).trim(),
        "decision_stream_id":text(&d["stream_binding"]["decision_stream_id"]).trim()});
    let execution = bar_time["streams"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|s| s["stream_id"] == binding["execution_stream_id"])
        .ok_or_else(|| invalid("execution stream is not declared"))?;
    let mut external = d["external_features"]
        .as_array()
        .cloned()
        .unwrap_or_default();
    if let Some(reference) = benchmark_reference(d, provider, execution, &external)? {
        external.push(reference);
    }
    calendar(d, c["universe"]["symbols"].as_array().unwrap(), &external)?;
    let mut provider_config = object(d);
    for key in ["bar_time", "stream_binding", "evaluation_window", "panel_pit"]
        .into_iter()
        .chain(CALENDAR_FIELDS)
    {
        provider_config.remove(key);
    }
    if provider == "binance"
        && provider_config["provider_options"]["market_type"] == "usdt_perpetual"
    {
        let pin = std::env::var("LO2CIN4BT_BINANCE_CONTRACT_SPEC_SHA256").unwrap_or_else(|_| {
            crate::binance_market_data_ingress::contract_spec::BUILTIN_SHA256.into()
        });
        let options = provider_config.get_mut("provider_options").unwrap();
        if options
            .get("archived_contract_spec_sha256")
            .is_some_and(|v| v != &pin)
        {
            return Err(invalid(
                "Binance archived contract spec request pin differs",
            ));
        }
        options["archived_contract_spec_sha256"] = json!(pin);
    }
    let mut required_ops = BTreeSet::new();
    for section in [
        "factor_pipeline",
        "computed_fields",
        "signals",
        "selection",
        "rebalance",
    ] {
        collect_ops(&c[section], &mut required_ops)?;
    }
    for (_, op) in crate::cross_sectional::operations(&c["selection"], &c["allocation"]) {
        required_ops.insert(text(&operation(op)?["canonical_id"]).to_owned());
    }
    for (_,op) in crate::execution_policy::operations(d,c,&c["rebalance"]) {
        required_ops.insert(text(&operation(op)?["canonical_id"]).to_owned());
    }
    let required_actions: BTreeSet<_> = c["fill_model"]["actions"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|a| text(&a["action"]).trim())
        .filter(|a| !a.is_empty())
        .collect();
    let mut output = json!({
        "schema_version":"engine_request.v2","contract_id":"lo2cin4bt.engine_request.v2","request_id":candidate,
        "strategy":{"base_strategy_id":id,"strategy_id":candidate,"strategy_mode_id":p["strategy_mode_id"],
            "strategy_profile_id":p["strategy_profile_id"],"strategy_preset_id":optional_text(&p["strategy_preset_id"]),
            "plan_hash":plan_hash,"profile_contract":profile,"stream_binding":binding,
            "decision_plan":{"factor_pipeline":c["factor_pipeline"],"computed_fields":c["computed_fields"],
                "signals":c["signals"],"selection":c["selection"],"allocation":c["allocation"],"rebalance":c["rebalance"],
                "required_operations":required_ops,"required_actions":required_actions}},
        "workflow":{"workflow_id":workflow,"run_scope":scope,"parameter_domains":c["parameter_domains"],
            "resolved_parameters":{},"combo_guard":guard,"window":window(d,sim,&c["fill_model"],workflow)?},
        "data_requirements":{"bundle_schema_version":"market_data_bundle.v3","provider":provider,"symbols":c["universe"]["symbols"],
            "provider_config":provider_config,"universe_config":c["universe"],"bar_time":bar_time,
            "start_date":dates[0],"end_date":dates[1],"start_policy":optional_text(&d["start_policy"]),
            "external_features":external,"benchmark":d["benchmark"]},
        "simulation":{"account":sim["account"],"venue":sim["venue"],"clock":sim["clock"],
            "fill_model":c["fill_model"],"risk":c["risk"]},
        "outputs":{"result_contract":"canonical_result_bundle.v1","validation_contract":"result_validation_report.v1",
            "requested":c["outputs"],"metricstracker":c["metricstracker"],"statanalyser":c["statanalyser"]},
        "lineage":{"source_schema_version":c["schema_version"],"source_config_hash":hash(c,false),"plan_hash":plan_hash}
    });
    if let Some(spec)=d.get("panel_pit") {
        output["data_requirements"]["panel_pit"]=json!(crate::panel_pit::freeze(root,spec).map_err(invalid)?);
    }
    for key in ["execution","cost_model"] {
        if let Some(policy)=c.get(key) {
            output["simulation"][key]=policy.clone();
        }
    }
    for key in ["cash_quantity_capability", "instrument_terms"] {
        if let Some(v) = sim.get(key) {
            output["simulation"][key] = v.clone();
        }
    }
    for key in ["request_coverage", "evaluation_policy"]
        .into_iter()
        .chain(CALENDAR_FIELDS)
    {
        if let Some(v) = d
            .get(key)
            .filter(|v| key != "request_coverage" || !v.is_null())
        {
            output["data_requirements"][key] = v.clone();
        }
    }
    if let Some(cash) = sim.get("cash_quantity_capability") {
        output["simulation"]["account"]["starting_balance_atoms"] = json!(balance_atoms(
            &sim["account"]["starting_balance"],
            &cash["money_scale"]
        )?);
    }
    if let Some(perp) = sim.get("perpetual_execution_config") {
        let [symbol] = c["universe"]["symbols"].as_array().unwrap().as_slice() else {
            return Err(invalid(
                "perpetual_config: one instrument per account required",
            ));
        };
        let wallet = balance_atoms(
            &sim["account"]["starting_balance"],
            &perp["account"]["scales"]["money_scale"],
        )?;
        let mut model = perp.clone();
        model["schema_version"] = json!("perpetual_execution_request.v2");
        model["account"]["initial_wallet"] = json!(wallet);
        model["account"]["identity"] = json!({"execution_id":candidate,"candidate_id":candidate,
            "account_id":"local_simulated_perpetual","strategy_id":candidate,
            "base_currency":sim["account"]["base_currency"],"instrument":symbol});
        output["simulation"]["account"]["starting_balance_atoms"] = json!(wallet);
        output["simulation"]["perpetual_execution_spec"] = model;
    }
    output["request_hash"] = json!(hash(&output, false));
    Ok(output)
}

fn window(d: &Value, sim: &Value, fill: &Value, workflow: &str) -> Result<Value, CompileError> {
    let Some(w) = d.get("evaluation_window") else {
        return Ok(Value::Null);
    };
    let matrix = workflow == "parameter_matrix";
    let cash = &sim["cash_quantity_capability"];
    if !(workflow == "single_backtest"
        || matrix
            && (sim["account"]["balance_mode"] == "portfolio_weights_v1"
                || sim.get("perpetual_execution_config").is_some()
                || (cash.is_null()
                    || cash["schema_version"] == "cash_quantity_execution.v4"
                        && fill["position_policy"]["on_entry_signal_while_holding"]
                            == "reset_timer")
                    && d["evaluation_policy"]["start_mode"] == "cold_start"
                    && d["external_features"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .any(|x| x["alignment"]["policy_version"] == "asof_available.v1")))
    {
        return Err(invalid(
            "data.evaluation_window requires a supported single or Matrix workflow",
        ));
    }
    let h = date(text(&w["history_start"]))?;
    let start = date(text(&w["score_start"]))?;
    let end = date(text(&w["score_end"]))?;
    let coherent_seed = match text(&d["evaluation_policy"]["start_mode"]) {
        "cold_start" => h == start,
        "prehistory" => h < start,
        _ => false,
    };
    if !coherent_seed || start > end {
        return Err(invalid(
            "evaluation_window does not match the declared start mode and score bounds",
        ));
    }
    let from = date(text(&d["start_date"]))?;
    let to = date(text(&d["end_date"]))?;
    if h < from || end >= to {
        return Err(invalid(
            "evaluation window must fit in the declared data request",
        ));
    }
    use crate::static_exchange_calendars::{static_is_trading_day, StaticCalendarId};
    let cal = StaticCalendarId::parse_strict(text(&d["bar_time"]["session_model"]["calendar_id"]))
        .map_err(|e| invalid(e.to_string()))?;
    for label in [h, start, end] {
        if !static_is_trading_day(cal, label).map_err(|e| invalid(e.to_string()))? {
            return Err(invalid(format!(
                "{label} must be a {} session label",
                cal.as_str()
            )));
        }
    }
    Ok(json!({"history_start":h.to_string(),"start":start.to_string(),"end":end.to_string()}))
}

fn date(s: &str) -> Result<NaiveDate, CompileError> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .filter(|d| d.to_string() == s)
        .ok_or_else(|| invalid(format!("invalid YYYY-MM-DD date: {s}")))
}

pub(crate) fn instant(s: &str) -> Result<DateTime<Utc>, CompileError> {
    if let Ok(t) = DateTime::parse_from_rfc3339(s) {
        return Ok(t.to_utc());
    }
    if let Ok(d) = date(s) {
        return Ok(d.and_hms_opt(0, 0, 0).unwrap().and_utc());
    }
    for f in ["%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%d %H:%M:%S%.f"] {
        if let Ok(t) = NaiveDateTime::parse_from_str(s, f) {
            return Ok(t.and_utc());
        }
    }
    Err(invalid(format!("invalid data window boundary: {s}")))
}

fn calendar(d: &Value, symbols: &[Value], features: &[Value]) -> Result<(), CompileError> {
    let supported = |v: &str| crate::exchange_calendar::ExchangeCalendarId::parse_strict(v).is_ok();
    let execution = text(&d["bar_time"]["session_model"]["calendar_id"]);
    if CALENDARS[execution]["execution"] != true {
        return Err(invalid(format!(
            "unsupported execution calendar {execution}"
        )));
    }
    if d.get("calendar").is_some_and(|v| !supported(text(v))) {
        return Err(invalid("data.calendar unsupported calendar id"));
    }
    for (symbol, id) in object(&d["asset_calendars"]) {
        if !symbols.iter().any(|v| v == &symbol) || !supported(text(&id)) {
            return Err(invalid(format!("invalid data.asset_calendars[{symbol}]")));
        }
    }
    for (key, spec) in object(&d["calendar_overrides"]) {
        if !supported(&key) && !symbols.iter().any(|v| v == &key) {
            return Err(invalid(format!("unknown calendar override {key}")));
        }
        let dates = |field: &str| {
            spec[field]
                .as_array()
                .into_iter()
                .flatten()
                .map(|v| date(text(v)))
                .collect::<Result<BTreeSet<_>, _>>()
        };
        if !dates("extra_holidays")?.is_disjoint(&dates("extra_trading_days")?) {
            return Err(invalid(
                "calendar overrides declare dates as both holiday and trading day",
            ));
        }
    }
    for feature in features {
        let id = text(&feature["calendar_id"]);
        if CALENDARS.get(id).is_none() {
            return Err(invalid(format!("unknown reference calendar {id}")));
        }
        if feature["alignment"]["session_relation"] == "previous_source_session"
            && (CALENDARS[id]["independent"] != true
                || CALENDARS[id]["timezone"] != feature["timezone"])
        {
            return Err(invalid(format!(
                "previous source session requires independent calendar evidence for {id}"
            )));
        }
    }
    Ok(())
}

fn benchmark_reference(
    d: &Value,
    provider: &str,
    stream: &Value,
    features: &[Value],
) -> Result<Option<Value>, CompileError> {
    let b = &d["benchmark"];
    let symbol = b.as_str().unwrap_or_else(|| text(&b["symbol"])).trim();
    if symbol.is_empty() {
        return Ok(None);
    }
    let mut name = String::new();
    for ch in symbol.chars() {
        if ch.is_ascii_alphanumeric() {
            name.push(ch.to_ascii_lowercase());
        } else if !name.is_empty() && !name.ends_with('_') {
            name.push('_');
        }
    }
    let name = name.trim_end_matches('_');
    if name.is_empty() {
        return Err(invalid(
            "external benchmark symbol cannot produce a feature identity",
        ));
    }
    let feature_id = format!("benchmark_{name}");
    if features.iter().any(|f| f["feature_id"] == feature_id) {
        return Err(invalid(
            "external benchmark reference feature_id conflicts with an existing external feature",
        ));
    }
    let provider = optional_text(&b["provider"])
        .or_else(|| optional_text(&b["provider_id"]))
        .unwrap_or(provider);
    let start = instant(text(&d["start_date"]).trim())?.to_rfc3339_opts(SecondsFormat::Secs, true);
    let end = instant(text(&d["end_date"]).trim())?.to_rfc3339_opts(SecondsFormat::Secs, true);
    let spec = &stream["bar_spec"];
    let unit = text(&spec["unit"]);
    let step = positive_integer(&spec["step"])
        .ok_or_else(|| invalid("external benchmark bar_spec.step must be a positive integer"))?;
    let (kind, age) = match unit {
        "minute" => ("bar", format!("PT{step}M")),
        "hour" => ("bar", format!("PT{step}H")),
        "day" => ("session", format!("P{step}D")),
        _ => ("session", "P1D".into()),
    };
    let session = &d["bar_time"]["session_model"];
    let (cal, tz) = (&session["calendar_id"], &session["timezone"]);
    Ok(Some(json!({
        "feature_id":feature_id,"schema_version":"external_feature_time.v1","contract_id":"lo2cin4bt.external_feature_time.v1",
        "source":{"kind":"provider_bars","provider_id":provider,"symbol":symbol,"window":{"start":start,"end_exclusive":end}},
        "field":"close","bar_spec":{"aggregation":"time","step":spec["step"],"unit":unit,"price_type":"last","partial_final_bar_policy":"omit"},
        "calendar_id":cal,"timezone":tz,"availability":{"model":format!("provider_{kind}_close_plus_assumed_lag"),
            "lag":"PT0S","lag_semantics":"fixture_assumption_not_historical_provider_fact",
            "identity_component":format!("benchmark_{kind}_close"),"display_value":format!("{symbol} benchmark source-{kind} close"),
            "event_time_field":"event_timestamp","available_time_field":"available_timestamp","max_age":age},
        "alignment":{"destination_execution_stream_id":stream["stream_id"],"destination_calendar_id":cal,"destination_timezone":tz,
            "session_relation":"same_official_session_label","carry_policy":"forbidden",
            "order_cutoff":{"model":"explicit_utc_timestamp_evidence","timestamp_field":"order_cutoff_timestamp",
                "destination_open_field":"destination_open_timestamp","comparison":"available_time <= order_cutoff < destination_session_open"},
            "close_action":"pre_scheduled_destination_session_close","missing_destination_close":"fail_run"},
        "validator_replay":{"source":"raw_market_data_bundle_v3_tables","policy":"non_circular_recompute",
            "evidence_fields":["source_row_id","value","event_timestamp","available_timestamp","source_session_label","destination_session_label",
                "order_cutoff_timestamp","destination_open_timestamp","scheduled_close_timestamp"]}
    })))
}

fn collect_ops(v: &Value, out: &mut BTreeSet<String>) -> Result<(), CompileError> {
    match v {
        Value::Object(map) => {
            if v["op"] == "indicator.formula" {
                out.insert("indicator.formula".into());
                return Ok(());
            }
            for (key, item) in map {
                if key == "op" {
                    out.insert(text(&operation(text(item))?["canonical_id"]).to_owned());
                } else {
                    collect_ops(item, out)?;
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_ops(item, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Discoverable building blocks and output combinations. An individual
/// strategy still has to pass compilation, route and evidence checks.
pub fn capabilities() -> Value {
    let mut catalog = crate::preflight::strategy_capabilities();
    let connections: Map<_, _> = crate::provider_authority::active().connectors.iter()
        .map(|(provider, c)| (provider.clone(), json!({
            "connector_id": c.connector_id, "scopes": c.supported_scopes
        }))).collect();
    catalog["connectors"] = Value::Object(connections);
    catalog["strategy_blocks"] = blocks::capabilities();
    catalog
}

fn operation(id: &str) -> Result<&'static Value, CompileError> {
    let id = id.trim().to_lowercase();
    if let Some(canonical) = OPS["alias_map"][&id].as_str() {
        return OPS["ops"]
            .as_array()
            .unwrap()
            .iter()
            .find(|op| op["canonical_id"] == canonical)
            .ok_or_else(|| invalid(format!("Unsupported Strategy Building Block op: {id}")));
    }
    if id.starts_with("extension.") {
        return Err(CompileError::UnsupportedExtension(id));
    }
    Err(invalid(format!(
        "Unsupported Strategy Building Block op: {id}"
    )))
}

fn optional_text(v: &Value) -> Option<&str> {
    v.as_str().map(str::trim).filter(|s| !s.is_empty())
}
fn text(v: &Value) -> &str {
    v.as_str().unwrap_or("")
}
fn object(v: &Value) -> Map<String, Value> {
    v.as_object().cloned().unwrap_or_default()
}
fn number(v: &Value) -> Option<f64> {
    v.as_f64()
        .or_else(|| v.as_str()?.parse().ok())
        .filter(|v| v.is_finite())
}
fn positive_integer(v: &Value) -> Option<u64> {
    v.as_u64()
        .or_else(|| {
            number(v)
                .filter(|n| *n >= 1.0 && *n < u64::MAX as f64)
                .map(|n| n as u64)
        })
        .filter(|n| *n > 0)
}

fn truth(v: &Value) -> bool {
    match v {
        Value::Null => false,
        Value::Bool(v) => *v,
        Value::Number(n) => n.as_f64() != Some(0.0),
        Value::String(s) => !s.is_empty(),
        Value::Array(v) => !v.is_empty(),
        Value::Object(v) => !v.is_empty(),
    }
}

fn balance_atoms(v: &Value, scale: &Value) -> Result<String, CompileError> {
    let fail =
        || invalid("starting_balance is not exactly representable at the declared money_scale");
    let (value, places) = decimal(v).ok_or_else(fail)?;
    let scale = scale.as_u64().filter(|s| *s <= 9).ok_or_else(fail)? as u32;
    let atoms = if scale >= places {
        value
            .checked_mul(10_i128.checked_pow(scale - places).ok_or_else(fail)?)
            .ok_or_else(fail)?
    } else {
        let divisor = 10_i128.checked_pow(places - scale).ok_or_else(fail)?;
        if value % divisor != 0 {
            return Err(fail());
        }
        value / divisor
    };
    Ok(i64::try_from(atoms)
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(fail)?
        .to_string())
}

fn decimal(v: &Value) -> Option<(i128, u32)> {
    let owned;
    let s = if let Some(s) = v.as_str() {
        s.trim()
    } else if v.is_number() {
        owned = v.to_string();
        &owned
    } else {
        return None;
    };
    let (body, exp) = match s.split_once(['e', 'E']) {
        Some((body, exp)) => (body, exp.parse::<i32>().ok()?),
        None => (s, 0),
    };
    let (int, frac) = body.split_once('.').unwrap_or((body, ""));
    let mut n: i128 = format!("{int}{frac}").parse().ok()?;
    let scale = i32::try_from(frac.len()).ok()?.checked_sub(exp)?;
    if scale < 0 {
        n = n.checked_mul(10_i128.checked_pow(scale.unsigned_abs())?)?;
    }
    Some((n, scale.max(0) as u32))
}

// These three identities predate JCS. Preserve integral floats, exponent
// spelling, Unicode code-point key order, and the plan's ASCII escape mode.
pub(crate) fn hash(v: &Value, ascii: bool) -> String {
    let mut encoded = String::new();
    encode(v, ascii, &mut encoded);
    format!("{:x}", Sha256::digest(encoded.as_bytes()))
}

pub(crate) fn encode(v: &Value, ascii: bool, out: &mut String) {
    match v {
        Value::Object(o) => {
            out.push('{');
            let mut keys: Vec<_> = o.keys().collect();
            keys.sort_unstable();
            for (i, key) in keys.into_iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                encode(&json!(key), ascii, out);
                out.push(':');
                encode(&o[key], ascii, out);
            }
            out.push('}');
        }
        Value::Array(a) => {
            out.push('[');
            for (i, item) in a.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                encode(item, ascii, out);
            }
            out.push(']');
        }
        Value::Number(n) if n.is_f64() => {
            let s = format!("{:?}", n.as_f64().unwrap());
            if let Some((mantissa, exp)) = s.split_once('e') {
                let exp = exp.parse::<i32>().unwrap();
                write!(out, "{mantissa}e{exp:+03}").unwrap();
            } else {
                out.push_str(&s);
            }
        }
        Value::String(_) => {
            let encoded = serde_jcs::to_string(v).expect("JSON string is JCS serializable");
            for ch in encoded.chars() {
                if ascii && ch >= '\u{7f}' {
                    for u in ch.encode_utf16(&mut [0; 2]) {
                        write!(out, "\\u{u:04x}").unwrap();
                    }
                } else {
                    out.push(ch);
                }
            }
        }
        _ => out.push_str(&v.to_string()),
    }
}
