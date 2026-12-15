//! Build the buy-and-hold account from the same declarations and cash engine.

use std::path::{Path, PathBuf};

use serde_json::{json, Value};

use super::reports::{publish_view, valuations};
use super::{
    checkpoint, error, measure, read_json, string, write_json, CandidateArtifacts,
    PublishInput,
};
use crate::desktop_runner::backtest::{ingress, IngressRunner, Submission};
use crate::engine_runtime::{
    execute_engine_request_v3_with_callbacks, EngineRequestExecutionV3Input,
};
use crate::perpetual_benchmark_report::{self, Account, PairInput, SourceContract, SourceIdentity};
use crate::strategy_compiler::{compile, hash};

pub(in crate::desktop_runner::backtest::publication) struct Benchmark {
    request: Value,
    result: Value,
    declaration: Value,
    path: PathBuf,
    external_manifest: Option<PathBuf>,
}

type Operations<'a> = (
    &'a IngressRunner<'a>,
    &'a dyn Fn() -> bool,
    &'a dyn Fn(Value),
);

pub(in crate::desktop_runner::backtest::publication) fn prepare(
    submission: &Submission,
    config: &Value,
    primary: &Value,
    (bundle, manifest): (&Path, &Value),
    managed: &Path,
    (acquire, canceled, progress): Operations<'_>,
) -> Result<Option<Benchmark>, String> {
    let declaration = &config["data"]["tradable_benchmark"];
    if !declaration.is_object() {
        return Ok(None);
    }
    if declaration["kind"] != "buy_and_hold" {
        return Err("Invalid native buy-and-hold declaration".into());
    }
    let primary_symbols = primary["data_requirements"]["symbols"]
        .as_array()
        .ok_or("Missing primary instruments")?;
    let explicit = declaration.get("execution_policy").is_some();
    let policy = declaration["execution_policy"]
        .as_str()
        .unwrap_or("first_session_close.v1");
    if !matches!(
        policy,
        "first_session_close.v1" | "first_eligible_close.v1" | "first_eligible_open.v1"
    ) {
        return Err("Invalid native buy-and-hold execution policy".into());
    }
    let implicit_weight;
    let weights = if !explicit && primary_symbols.len() == 1 && declaration.get("weights").is_none()
    {
        implicit_weight =
            serde_json::Map::from_iter([(string(&primary_symbols[0])?.to_owned(), json!(1))]);
        &implicit_weight
    } else {
        declaration["weights"]
            .as_object()
            .ok_or("Native buy-and-hold requires weights")?
    };
    let weights = weights
        .iter()
        .map(|(symbol, weight)| {
            weight
                .as_f64()
                .filter(|weight| weight.is_finite() && *weight >= 0.0)
                .map(|weight| (symbol.as_str(), weight))
                .ok_or("Invalid native buy-and-hold weight")
        })
        .collect::<Result<Vec<_>, _>>()?;
    if (weights.iter().map(|(_, weight)| weight).sum::<f64>() - 1.0).abs() > 1e-12 {
        return Err("Native buy-and-hold weights must sum to one".into());
    }
    let external = weights.iter().find(|(symbol, weight)| {
        *weight > 0.0
            && !primary_symbols
                .iter()
                .any(|known| known.as_str() == Some(symbol))
    });
    if external.is_some() && primary["data_requirements"]["provider_config"].get("sealed_bundle_reuse").is_some() {
        return Err("data.sealed_bundle_reuse: independent benchmark symbol is outside the execution bundle".into());
    }
    let mut hold = if explicit {
        let mut hold = super::super::benchmark::hold_config(config, primary, declaration)?;
        hold["platform"]["strategy_profile_id"] = json!("allocation_portfolio");
        hold["fill_model"]["actions"] = json!([{"signal":"rebalance","action":"set_target_weights","offset_bars":0,
            "price":if policy == "first_eligible_open.v1" { "open" } else { "close" }}]);
        hold
    } else {
        legacy_hold_config(config, primary, declaration)?
    };
    // A static benchmark shares the price seal and costs, never strategy
    // disclosures, membership or factor inputs.
    hold.as_object_mut().unwrap().remove("execution");
    hold["data"].as_object_mut().unwrap().remove("panel_pit");
    let cap = &mut hold["simulation"]["cash_quantity_capability"];
    if explicit {
        cap["raw_price_source"]["execution_price_field"] = json!("close");
        cap["execution_timing"] = json!({"mode":"scheduled_bar_proxy","reference_policy":"previous_completed_close",
            "rebalance_ordering":if cap["schema_version"] == "cash_quantity_execution.v5" { "reduce_then_short_then_long" } else { "sell_then_canonical_buy" }});
    }
    cap.as_object_mut().unwrap().remove("instrument_policies");
    let window = &primary["workflow"]["window"];
    let root = managed.join("benchmark_accounts");
    std::fs::create_dir(&root).map_err(error)?;
    if let Some(&(symbol, weight)) = external {
        if weights.len() != 1
            || weight != 1.0
            || config["data"]["provider"] != "yfinance"
            || config["data"]["benchmark"]["symbol"] != symbol
            || config["data"]["benchmark"]["provider"] != "yfinance"
        {
            return Err("An independent cash benchmark requires the declared same-provider comparison symbol".into());
        }
        let currency = cap["base_currency"].clone();
        hold["universe"] = json!({"symbols":[symbol],"universe_policy":"all_symbols"});
        hold["simulation"]["instrument_terms"] = json!([{"symbol":symbol,"instrument_id":symbol,
            "settlement_currency":currency,"corporate_action_status":"stock_basis_action_evidence"}]);
        hold["risk"]["max_positions"] = json!(1);
        let data = hold["data"]
            .as_object_mut()
            .ok_or("Missing cash benchmark data contract")?;
        for key in ["external_features", "benchmark"] {
            data.remove(key);
        }
    } else if explicit {
        hold["allocation"]["weights"] = Value::Object(
            primary_symbols
                .iter()
                .map(|symbol| {
                    let symbol = string(symbol)?;
                    Ok((
                        symbol.to_owned(),
                        declaration["weights"]
                            .get(symbol)
                            .cloned()
                            .unwrap_or(json!(0)),
                    ))
                })
                .collect::<Result<_, String>>()?,
        );
        if policy != "first_session_close.v1" && window["history_start"] == window["start"] {
            hold["fill_model"]["actions"][0]["offset_bars"] = json!(1);
        }
    }
    let id = format!(
        "benchmark_hold_{}",
        &hash(
            &json!({"declaration":declaration,"window":window,
        "source":manifest["seal"]["content_hash"],"config":hold}),
            true
        )[..24]
    );
    hold["metadata"]["strategy_id"] = json!(id);
    let mut request = compile(&serde_json::to_vec(&hold).map_err(error)?, crate::strategy_compiler::AdmissionIntent::NewRun).map_err(error)?
        ["engine_request"]
        .clone();
    request["request_id"] = json!(id);
    request["workflow"]["window"] = window.clone();
    let external_source = if external.is_some() {
        let source = root.join("source");
        std::fs::create_dir(&source).map_err(error)?;
        let planned = ingress::plan(submission, &request)?.materialize(&source)?;
        let sealed = acquire(planned, canceled, progress)?;
        std::fs::remove_file(source.join("ingress_session_windows.parquet")).map_err(error)?;
        let path = PathBuf::from(string(&sealed["bundle_root"])?).join("manifest.json");
        let manifest = read_json(&path)?;
        Some((path, manifest))
    } else {
        request["data_requirements"] = primary["data_requirements"].clone();
        request["data_requirements"].as_object_mut().unwrap().remove("panel_pit");
        None
    };
    let (bundle, manifest) = external_source
        .as_ref()
        .map_or((bundle, manifest), |(path, manifest)| {
            (path.parent().unwrap(), manifest)
        });
    let mut unbound = [request];
    super::bind_stock_source(bundle, manifest, &mut unbound, canceled)?;
    let [mut request] = unbound;
    request.as_object_mut().unwrap().remove("request_hash");
    request["request_hash"] = json!(hash(&request, false));
    if comparison_terms(primary) != comparison_terms(&request) {
        return Err("Cash buy-and-hold economics differ from the primary account".into());
    }
    let result = execute_engine_request_v3_with_callbacks(
        serde_json::from_value::<EngineRequestExecutionV3Input>(json!({
            "engine_request":request,"market_data_bundle":manifest,"market_data_bundle_root":bundle,
            "artifact_output_dir":root,"artifact_run_id":super::super::perpetual::storage_id(string(&request["strategy"]["strategy_id"])?),
        })).map_err(error)?, canceled, progress).map_err(error)?;
    if result["cash_native_validation"]["status"] != "valid"
        || result["cash_performance"]["request_hash"] != request["request_hash"]
        || result["cash_performance"]["source_content_hash"] != manifest["seal"]["content_hash"]
    {
        return Err("Native cash buy-and-hold validation differs".into());
    }
    let path = root.join("bound_benchmark_request.json");
    write_json(&path, &request)?;
    Ok(Some(Benchmark {
        request,
        result,
        declaration: declaration.clone(),
        path,
        external_manifest: external_source.map(|(path, _)| path),
    }))
}

fn legacy_hold_config(
    config: &Value,
    primary: &Value,
    declaration: &Value,
) -> Result<Value, String> {
    let mut hold = config.clone();
    let window = &primary["workflow"]["window"];
    hold["data"]
        .as_object_mut()
        .ok_or("Missing cash hold data")?
        .remove("tradable_benchmark");
    hold["data"]["evaluation_policy"] = json!({"contract_version":"evaluation-policy.v1",
        "start_mode":if string(&window["history_start"])? < string(&window["start"])? { "prehistory" } else { "cold_start" }});
    hold["data"]["evaluation_window"] = json!({"history_start":window["history_start"],"score_start":window["start"],"score_end":window["end"]});
    let first = string(&hold["data"]["start_date"])?
        .split('T')
        .next()
        .unwrap();
    hold["data"]["start_date"] = json!(first.min(string(&window["history_start"])?));
    let last = string(&hold["data"]["end_date"])?
        .split('T')
        .next()
        .unwrap();
    hold["data"]["end_date"] = json!(last);
    if let Some(limits) = hold.get_mut("combo_limits").and_then(Value::as_object_mut) {
        limits.remove("execution_selection");
    }
    hold["platform"]["workflow_id"] = json!("single_backtest");
    hold["parameter_domains"] = json!({});
    if primary["data_requirements"]["symbols"]
        .as_array()
        .is_some_and(|symbols| symbols.len() == 1)
    {
        hold["computed_fields"] = json!([{"name":"hold_decision","op":"transform.where","source":"close","condition":"gt",
            "value":0,"true_value":1,"false_value":1}]);
        hold["signals"] = json!({"entry":{"field":"hold_decision","op":"gt","value":0},"exit":{"field":"hold_decision","op":"lt","value":0}});
        // The benchmark buys at full allocation on the execution clock.
        hold["allocation"].as_object_mut().unwrap().remove("target_exposure");
        hold["allocation"]["target_weight"] = json!(1);
        hold["fill_model"]["position_policy"] = json!({"on_entry_signal_while_holding":"ignore_new_signal"});
        hold["data"]["stream_binding"]["decision_stream_id"] =
            hold["data"]["stream_binding"]["execution_stream_id"].clone();
    } else {
        if hold["allocation"]["method"] != "fixed_weights" {
            return Err("Native multi-asset hold requires a fixed-weight source".into());
        }
        hold["allocation"]["weights"] = declaration["weights"].clone();
        hold["computed_fields"] = json!([]);
        hold["signals"] = json!({});
        hold["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
    }
    Ok(hold)
}

fn comparison_terms(request: &Value) -> Value {
    let mut sim = super::super::benchmark::comparison_terms(request);
    sim.as_object_mut().unwrap().remove("execution");
    sim.as_object_mut()
        .unwrap()
        .remove("perpetual_execution_spec");
    let cap = &mut sim["cash_quantity_capability"];
    for key in [
        "stock_price_basis_policy",
        "instrument_policies",
        "execution_timing",
    ] {
        cap.as_object_mut().unwrap().remove(key);
    }
    for (section, keys) in [
        (
            "raw_price_source",
            ["source_identity", "execution_price_field"],
        ),
        (
            "settlement_currency_source",
            ["source_identity", "instrument"],
        ),
    ] {
        if let Some(values) = cap[section].as_object_mut() {
            for key in keys {
                values.remove(key);
            }
        }
    }
    if let Some(policy) = cap.get_mut("corporate_actions") {
        for key in ["splits", "dividends"] {
            if matches!(
                policy[key]["mode"].as_str(),
                Some("verified_none" | "source_required")
            ) {
                policy[key]["mode"] = json!("same_provider_verified_actions");
            }
        }
    }
    sim
}

fn account(
    result: &Value,
    request: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<Account, String> {
    let perf = &result["cash_performance"];
    Ok(Account {
        candidate_id: string(&perf["candidate_id"])?.into(),
        request_hash: string(&perf["request_hash"])?.into(),
        source_bundle_id: string(&perf["source_bundle_id"])?.into(),
        source_content_hash: string(&perf["source_content_hash"])?.into(),
        result_hash: string(&perf["result_hash"])?.into(),
        terms: comparison_terms(request),
        window: request["workflow"]["window"].clone(),
        performance: perf["metrics"].clone(),
        valuations: valuations(result, canceled)?,
    })
}

pub(super) fn publish(
    saved: &mut CandidateArtifacts<'_>,
    input: &PublishInput<'_>,
    request: &Value,
    result: &Value,
) -> Result<(), String> {
    checkpoint(saved.canceled)?;
    let perf = &result["cash_performance"];
    let native = saved.path(&perf["metrics"]["Native_result_path"])?;
    let run = &input.submission.run_id;
    let Some(benchmark) = input.cash_benchmark else {
        return publish_view(
            saved,
            &native,
            "cash_account_benchmark_report",
            &json!({
            "schema_version":"perpetual_benchmark_report.v1","run_id":run,"candidate_id":saved.id,
            "available":false,"reason":"tradable_benchmark_not_requested","display_points":[],"market_price_reference_is_tradable":false}),
        );
    };
    let mut primary = account(result, request, saved.canceled)?;
    let mut hold = account(&benchmark.result, &benchmark.request, saved.canceled)?;
    let bp = &benchmark.result["cash_performance"];
    let mut normalization = None;
    if primary.valuations[0].session_label != hold.valuations[0].session_label {
        let formal = string(&request["workflow"]["window"]["start"])?;
        let normalize = |account: &mut Account, reference: &Value| -> Result<(), String> {
            let anchor = &mut account.valuations[0];
            if reference["kind"] != "initial_cash_reference"
                || reference["session_label"] != anchor.session_label
                || reference["financial_valuation"] != false
                || reference["trade"] != false
                || super::reports::nanos(&reference["timestamp"])? != anchor.observation_time_ns
            {
                return Err("Native benchmark opening anchor evidence differs".into());
            }
            anchor.session_label = formal.to_owned();
            Ok(())
        };
        normalize(&mut primary, &perf["opening_reference"])?;
        normalize(&mut hold, &bp["opening_reference"])?;
        normalization = Some(
            json!({"policy":"nonfinancial_opening_cash_anchor_formal_session.v1",
            "formal_session":formal,"original_opening_references":{"primary":perf["opening_reference"],"benchmark":bp["opening_reference"]}}),
        );
    }
    let source = |account: &Account| SourceIdentity {
        source_bundle_id: account.source_bundle_id.clone(),
        source_content_hash: account.source_content_hash.clone(),
    };
    let source_contract = SourceContract {
        schema_version: "independently_sealed_accounts.v1".into(),
        primary: source(&primary),
        benchmark: source(&hold),
    };
    let native_hold = saved.path(&bp["metrics"]["Native_result_path"])?;
    if read_json(&native_hold)? != crate::native_paths::cash_performance(bp) {
        return Err("Saved buy-and-hold performance differs".into());
    }
    let mut files = vec![
        benchmark.path.clone(),
        native_hold,
        saved.path(&bp["equity_curve"]["path"])?,
    ];
    if let Some(path) = &benchmark.external_manifest {
        let mut receipts=Vec::new();
        super::super::register_receipts(saved.app,path.parent().ok_or("Missing benchmark bundle")?,
            &read_json(path)?,&mut receipts,saved.canceled)?;
        for receipt in receipts {
            files.push(saved.app.join(string(&receipt["relative_path"])?));
        }
        files.push(path.clone());
    }
    for section in ["cash_ledger_result", "cash_valuation_result"] {
        for reference in benchmark.result[section]["artifacts"]
            .as_object()
            .ok_or("Missing hold-account artifacts")?
            .values()
        {
            for key in ["path", "manifest_path"] {
                if reference[key].is_string() {
                    files.push(saved.path(&reference[key])?);
                }
            }
        }
    }
    let distinct = files
        .iter()
        .map(|path| {
            let (size, digest) = measure(path, saved.canceled)?;
            Ok(json!({"path":super::relative(saved.app,path)?,"sha256":digest,"size_bytes":size}))
        })
        .collect::<Result<Vec<_>, String>>()?;
    let relation = json!({"schema_version":"tradable_benchmark_relation.v1","status":"validated_account_saved",
        "kind":"buy_and_hold","declaration":benchmark.declaration,"source_contract":source_contract,
        "source_bundle_id":primary.source_bundle_id,"source_content_hash":primary.source_content_hash,
        "primary":{"run_id":run,"candidate_id":saved.id,"request_hash":primary.request_hash,"result_hash":primary.result_hash},
        "benchmark":{"run_id":run,"candidate_id":hold.candidate_id,"request_hash":hold.request_hash,"result_hash":hold.result_hash},
        "window":primary.window,"files":distinct});
    let path = native.with_file_name("parent_relation.json");
    write_json(&path, &relation)?;
    let relation_hash =
        string(&saved.record(&path, super::super::ACCOUNT_FILE)?["content_hash"])?.to_owned();
    for path in files {
        if !saved
            .records
            .iter()
            .any(|record| saved.app.join(record["relative_path"].as_str().unwrap()) == path)
        {
            saved.records.push(super::artifact(
                saved.app,
                &path,
                super::super::ACCOUNT_FILE,
                None,
                saved.canceled,
            )?);
        }
    }
    let mut report = perpetual_benchmark_report::project(PairInput {
        run_id: run.clone(),
        relation_hash,
        primary,
        benchmark: hold,
        source_contract: Some(source_contract.clone()),
    })?;
    report["pair_contract"] = json!({"currency":perf["currency"],"money_scale":perf["money_scale"],"window":request["workflow"]["window"],
        "valuation_alignment":"complete_one_for_one_no_interpolation","validation":"mandatory_native_reports_and_committed_file_sha_rechecked",
        "benchmark_metrics_source":"validated_native_cash_performance.metrics","sample_basis":"all_native_valuation_rows_including_opening_anchor",
        "source_contract":source_contract,"benchmark_holdings":benchmark.declaration["weights"],"execution_policy":benchmark.declaration["execution_policy"]});
    if let Some(evidence) = normalization {
        report["pair_contract"]["opening_anchor_normalization"] = evidence;
    }
    publish_view(saved, &native, "cash_account_benchmark_report", &report)
}
