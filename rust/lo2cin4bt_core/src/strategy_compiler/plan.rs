use super::{hash, invalid, object, text, truth, CompileError};
use serde_json::{json, Value};

pub(super) fn build(c: &Value) -> Result<(String, Value, Value, Value), CompileError> {
    let p = &c["platform"];
    let (profile, preset, mode, workflow) = (
        text(&p["strategy_profile_id"]),
        text(&p["strategy_preset_id"]),
        text(&p["strategy_mode_id"]),
        text(&p["workflow_id"]),
    );
    let (d, s, a, r, f, k, signals) = (
        &c["data"],
        &c["selection"],
        &c["allocation"],
        &c["rebalance"],
        &c["fill_model"],
        &c["risk"],
        &c["signals"],
    );
    let symbols = c["universe"]["symbols"].as_array().unwrap();
    let fields = c["computed_fields"].as_array().unwrap();
    let action_count = f["actions"].as_array().map_or(0, Vec::len);
    let contract = profile_contract(c, symbols, action_count);
    let factor = truth(&c["factor_pipeline"]);
    let selecting = truth(s);
    let signaling = truth(signals);
    let rebalancing = truth(r);
    let optimize = truth(&c["parameter_domains"]);
    let rolling = workflow == "rolling_validation";
    let result = if symbols.len() == 1 && preset == "single_asset_signal" {
        "single_asset"
    } else {
        "portfolio"
    };
    let vector = !fields.is_empty() || factor || signaling || selecting || rebalancing;
    let mut producers = Vec::new();
    for (on, producer) in [
        (signaling, "signal_generation"),
        (selecting, "selection_and_ranking"),
        (rebalancing, "rebalance_trigger_evaluation"),
        (
            text(&f["timing"]).eq_ignore_ascii_case("timeline"),
            "timeline_action_compilation",
        ),
    ] {
        if on {
            producers.push(producer);
        }
    }
    producers.push(match profile {
        "selection_timing_portfolio" => "selection_timing_compile",
        "rotation_portfolio" => "rotation_compile",
        "allocation_portfolio" => "allocation_compile",
        "calendar_event_portfolio" => "calendar_event_compile",
        "pair_spread_portfolio" => "pair_spread_compile",
        "multi_leg_event_portfolio" => "multi_leg_timeline_compile",
        _ => return Err(invalid(format!("Unknown strategy_profile_id: {profile}"))),
    });
    let stages = [
        (
            "factor_data_preparation",
            factor,
            &["factor_input_frame", "data_quality"][..],
        ),
        ("factor_construction", factor, &["factor_frame"][..]),
        ("factor_preprocessing", factor, &["clean_factor_frame"][..]),
        ("factor_composite", factor, &["factor_score_frame"][..]),
        (
            "indicator_precompute",
            !fields.is_empty() || factor || signaling || selecting,
            &["indicator_frame"][..],
        ),
        (
            "signal_or_selection",
            signaling || selecting,
            &["signal_frame", "target_candidates"][..],
        ),
        (
            "target_weight_generation",
            signaling || selecting || rebalancing,
            &["target_weight_frame"][..],
        ),
        (
            "portfolio_accounting",
            true,
            &[
                "equity_curve",
                "trade_or_rebalance_events",
                "holdings",
                "asset_contribution",
            ][..],
        ),
    ];
    let stage_rows: Vec<_> = stages
        .iter()
        .map(|(id, enabled, outputs)| {
            json!({
                "id":id,"enabled":enabled,"outputs":outputs,
                "backend":if *id == "portfolio_accounting" {"sequential"} else {"vector"}
            })
        })
        .collect();
    let (axes, guard) = parameters(c)?;
    let domains = object(&c["parameter_domains"]);
    let domain_keys: Vec<_> = domains.keys().collect();
    let outputs: Vec<_> = c["outputs"]
        .as_object()
        .unwrap()
        .iter()
        .filter_map(|(key, v)| truth(v).then_some(key))
        .collect();
    let risk = json!({"max_positions":k["max_positions"],"max_gross_exposure":k["max_gross_exposure"],
        "long_short":text(&k["long_short"]),"allow_short":k["allow_short"]});
    let mut rebalance = json!({"trigger_op":text(&r["trigger"]["op"])});
    if let Some(window) = r.get("event_window") {
        rebalance["event_window"] = window.clone();
        rebalance["trigger"] = r["trigger"].clone();
        rebalance["actions"] = f.get("actions").cloned().unwrap_or_else(|| json!([]));
    }
    let benchmark = d["benchmark"]
        .as_str()
        .unwrap_or_else(|| text(&d["benchmark"]["symbol"]));
    let mut plan = json!({
        "schema_version":"execution_plan.v1","strategy_mode_id":mode,"strategy_profile_id":profile,
        "strategy_preset_id":preset,"workflow_id":workflow,"result_type":result,"universe_size":symbols.len(),
        "uses_factor_pipeline":factor,"vector_precompute":vector,"accounting_backend":"sequential",
        "execution_backend":"vector_hybrid","requires_portfolio_accounting":true,
        "can_optimize_parameters":optimize,"is_rolling_validation":rolling,"stages":stage_rows,
        "reason":"vector-hybrid: vector precompute for factors/indicators/signals/ranking, sequential accounting for cash, costs, turnover, holdings, and portfolio state",
        "resolved_strategy_snapshot":{
            "schema_version":"resolved_strategy_snapshot.v1","strategy_mode_id":mode,"strategy_profile_id":profile,
            "strategy_preset_id":preset,"workflow_id":workflow,"strategy_id":text(&c["metadata"]["strategy_id"]),
            "display_label":text(&p["display_label"]),"provider":text(&d["provider"]),"bar_time":d["bar_time"],
            "stream_binding":d["stream_binding"],"benchmark_symbol":benchmark.trim().to_uppercase(),
            "symbol_count":symbols.len(),"symbols":symbols,
            "selection":{"rank_by":text(&s["rank_by"]),"rank_order":text(&s["rank_order"]),"top_n":s["top_n"],
                "eligible_defined":truth(&s["eligible"])},
            "allocation":{"method":text(&a["method"]),"position_limit":a["position_limit"],"weights_defined":truth(&a["weights"])},
            "rebalance":rebalance,"fill_model":{"timing":text(&f["timing"]),"actions_count":action_count,
                "position_policy":object(&f["position_policy"])},
            "risk":risk,"factor_pipeline_enabled":factor,"computed_fields_count":fields.len(),
            "parameter_domain_keys":domain_keys,"profile_contract":contract,"outputs_enabled":outputs
        },
        "engine_capability_requirements":{
            "schema_version":"engine_capability_requirements.v1","strategy_mode_id":mode,"strategy_profile_id":profile,
            "strategy_preset_id":preset,"workflow_id":workflow,"result_type":result,"requires_typed_bar_time":true,
            "requires_portfolio_accounting":true,"requires_vector_precompute":vector,"supports_factor_pipeline":factor,
            "supports_parameter_matrix":optimize,"supports_walk_forward_analysis":optimize,"supports_rolling_validation":true,
            "workflow_support":{"single_backtest":true,"parameter_matrix":optimize,"walk_forward_analysis":optimize,
                "rolling_validation":true,"statanalyser":true},
            "timing_model":text(&f["timing"]),"bar_time":d["bar_time"],"stream_binding":d["stream_binding"],
            "max_positions":k["max_positions"],"selection_top_n":s["top_n"],"producer_requirements":producers
        },
        "canonical_runtime_plan":{
            "schema_version":"canonical_runtime_plan.v1","profile_id":profile,"preset_id":preset,"strategy_mode_id":mode,
            "workflow_id":workflow,"universe_shape":{"scope":result,"symbol_count":symbols.len(),"symbols":symbols},
            "decision_shape":{"has_entry_signal":truth(&signals["entry"]),"has_exit_signal":truth(&signals["exit"]),
                "has_selection":selecting,"rank_by":text(&s["rank_by"]),"top_n":s["top_n"],"has_factor_pipeline":factor},
            "allocation_shape":{"method":text(&a["method"]),"weights_defined":truth(&a["weights"]),
                "cash_policy":text(&a["cash_policy"]),"position_limit":a["position_limit"]},
            "risk_shape":risk,"execution_shape":{"timing":text(&f["timing"]),"actions_count":action_count,
                "rebalance_trigger":text(&r["trigger"]["op"]),"position_policy":object(&f["position_policy"])},
            "workflow_shape":{"parameter_domain_count":domains.len(),"parameter_domain_keys":domain_keys,
                "can_optimize_parameters":optimize,"is_rolling_validation":rolling},
            "profile_contract":contract,"producer_requirements":producers,
            "stage_ids":stages.map(|stage| stage.0)
        },
        "param_axes":axes,"combo_guard":guard
    });
    if !crate::execution_policy::operations(d,c,r).is_empty() {
        plan["execution_policies"]=json!({"panel_pit":d["panel_pit"],"execution":c["execution"],
            "cost_model":c["cost_model"],"rebalance":r});
    }
    if !crate::cross_sectional::operations(s, a).is_empty()
        || r.get("force_rebalance_on_unchanged_membership").is_some()
        || ["top_pct", "long_top_pct", "short_bottom_pct"].iter().any(|key| s.get(key).is_some())
    {
        plan["resolved_strategy_snapshot"]["rank_policy"] = json!({
            "selection":s, "allocation":a, "rebalance":r
        });
    }
    Ok((hash(&plan, true), contract, guard, json!(axes)))
}

fn profile_contract(c: &Value, symbols: &[Value], count: usize) -> Value {
    let (s, a, k, f, signals, p) = (
        &c["selection"],
        &c["allocation"],
        &c["risk"],
        &c["fill_model"],
        &c["signals"],
        &c["platform"],
    );
    let profile = text(&p["strategy_profile_id"]);
    let mut phases = Vec::new();
    let mut negative = false;
    let mut restore = false;
    for action in f["actions"].as_array().into_iter().flatten() {
        let phase = action["price"]
            .as_str()
            .unwrap_or_else(|| text(&action["phase"]))
            .trim()
            .to_lowercase();
        if !phase.is_empty() && !phases.contains(&phase) {
            phases.push(phase);
        }
        let weights = object(&action["weights"]);
        let any_negative = weights
            .values()
            .any(|v| v.as_f64().is_some_and(|w| w < 0.0));
        negative |= any_negative;
        restore |= !any_negative
            && weights
                .values()
                .any(|v| v.as_f64().is_some_and(|w| w > 0.0));
    }
    let holdings = [if s.get("second_rank").is_some() { &k["max_positions"] } else { &s["top_n"] }, &k["max_positions"]]
        .into_iter()
        .filter_map(super::positive_integer)
        .next();
    let mut out = match profile {
        "selection_timing_portfolio" => {
            json!({"contract_kind":"selection_timing","universe_scan":truth(s),
            "eligible_defined":truth(&s["eligible"]),"ranking_key":text(&s["rank_by"]),"rank_order":text(&s["rank_order"]),
            "holdings_cap":holdings,"entry_signal_defined":truth(&signals["entry"]),"exit_signal_defined":truth(&signals["exit"]),
            "allocation_method":text(&a["method"]),"allow_short":truth(&k["allow_short"]),"long_short_mode":text(&k["long_short"])})
        }
        "rotation_portfolio" => {
            json!({"contract_kind":"rotation","universe_scan":true,"ranking_key":text(&s["rank_by"]),
            "rank_order":text(&s["rank_order"]),"holdings_cap":holdings,"allocation_method":text(&a["method"])})
        }
        "allocation_portfolio" => {
            json!({"contract_kind":"allocation","allocation_method":text(&a["method"]),
            "weight_keys":object(&a["weights"]).keys().collect::<Vec<_>>()})
        }
        "calendar_event_portfolio" => {
            json!({"contract_kind":"calendar_event","timeline_actions_defined":count>0,
            "timeline_actions_count":count,"allocation_method":text(&a["method"])})
        }
        "pair_spread_portfolio" => {
            json!({"contract_kind":"pair_spread","leg_symbols":&symbols[..symbols.len().min(2)],
            "requires_short_exposure":true,"has_negative_weight_leg":negative,"timeline_actions_defined":count>0,
            "timeline_actions_count":count,"event_phases":phases,"allow_short":truth(&k["allow_short"]),
            "long_short_mode":text(&k["long_short"])})
        }
        "multi_leg_event_portfolio" => {
            json!({"contract_kind":"multi_leg_event","leg_symbols":symbols,
            "timeline_actions_defined":count>0,"timeline_actions_count":count,"event_phases":phases,
            "restore_actions_defined":restore,"allocation_method":text(&a["method"])})
        }
        _ => json!({"contract_kind":"generic"}),
    };
    if profile == "calendar_event_portfolio"
        && f["execution_model"] == "perpetual_ioc_bar_timeline.v2"
        && k["allow_short"] == true
    {
        out["allow_short"] = json!(true);
    }
    out["profile_id"] = json!(profile);
    out["preset_id"] = p["strategy_preset_id"].clone();
    out["symbol_count"] = json!(symbols.len());
    out
}

fn parameters(c: &Value) -> Result<(Vec<Value>, Value), CompileError> {
    let domains = c["parameter_domains"].as_object().unwrap();
    let mut axes = Vec::new();
    let mut total = None::<usize>;
    let limits = &c["combo_limits"];
    let mut selected = limits.get("execution_selection").cloned();
    if let Some(ref list) = selected {
        if c["platform"]["workflow_id"] != "parameter_matrix"
            || domains.is_empty()
            || list.as_array().is_none_or(Vec::is_empty)
        {
            return Err(invalid("invalid execution_selection"));
        }
    }
    for (name, spec) in domains {
        let (kind, values) = axis(spec)?;
        if !values.is_empty() {
            total = Some(
                total
                    .unwrap_or(1)
                    .checked_mul(values.len())
                    .ok_or_else(|| invalid("parameter grid is too large"))?,
            );
        }
        if let Some(rows) = selected.as_mut().and_then(Value::as_array_mut) {
            for row in rows {
                if row.as_object().is_none_or(|o| o.len() != domains.len()) {
                    return Err(invalid(
                        "execution_selection keys must exactly match parameter_domains",
                    ));
                }
                let v = row.get_mut(name).ok_or_else(|| {
                    invalid("execution_selection keys must exactly match parameter_domains")
                })?;
                *v = values
                    .iter()
                    .find(|candidate| {
                        candidate == &v
                            || (candidate.is_number()
                                && v.is_number()
                                && candidate.as_f64() == v.as_f64())
                    })
                    .ok_or_else(|| {
                        invalid(format!("execution_selection value outside domain: {name}"))
                    })?
                    .clone();
            }
        }
        axes.push(json!({"name":name,"value_count":values.len(),"domain_type":kind}));
    }
    let total = total.unwrap_or(0);
    let mut guard = json!({"warn_combos":limits["warn_combos"],"hard_cap_combos":limits["hard_cap_combos"],
        "estimated_total_combos":total,"domain_count":total,"selected_count":total,"window_cap_combos":limits["window_cap_combos"]});
    if let Some(selected) = selected {
        let rows = selected.as_array().unwrap();
        let unique: std::collections::BTreeSet<_> =
            rows.iter().map(|r| super::hash(r, false)).collect();
        if unique.len() != rows.len() {
            return Err(invalid(
                "execution_selection contains duplicate canonical combos",
            ));
        }
        guard["selected_count"] = json!(rows.len());
        guard["execution_selection"] = selected;
    }
    Ok((axes, guard))
}

pub(crate) fn axis(spec: &Value) -> Result<(String, Vec<Value>), CompileError> {
    let kind = if spec.is_array() {
        "list".into()
    } else if !spec.is_object() {
        "scalar".into()
    } else if !text(&spec["type"]).trim().is_empty() {
        text(&spec["type"]).trim().to_lowercase()
    } else if spec["values"].is_array() {
        "set".into()
    } else if spec.get("start").is_some() && spec.get("end").is_some() {
        "range".into()
    } else {
        "object".into()
    };
    let limit = || invalid("parameter domain axis exceeds the maximum of 100000 values");
    if let Some(values) = spec.as_array().or_else(|| spec["values"].as_array()) {
        if values.len() > 100_000 {
            return Err(limit());
        }
        return Ok((kind, values.clone()));
    }
    let mut values = Vec::new();
    if spec.get("start").is_some() && spec.get("end").is_some() {
        let parse =
            |v: &Value| super::decimal(v).ok_or_else(|| invalid("invalid parameter range number"));
        let (start, end, step) = (
            parse(&spec["start"])?,
            parse(&spec["end"])?,
            parse(spec.get("step").unwrap_or(&json!(1)))?,
        );
        let scale = start.1.max(end.1).max(step.1);
        let scaled = |(n, s): (i128, u32)| {
            10_i128
                .checked_pow(scale - s)
                .and_then(|m| n.checked_mul(m))
                .ok_or_else(limit)
        };
        let (start, end, step) = (scaled(start)?, scaled(end)?, scaled(step)?);
        if step != 0 {
            let unit = 10_i128.checked_pow(scale).ok_or_else(limit)?;
            let mut v = start;
            while if step > 0 { v <= end } else { v >= end } {
                if values.len() == 100_000 {
                    return Err(limit());
                }
                values.push(if v % unit == 0 {
                    json!(i64::try_from(v / unit).map_err(|_| limit())?)
                } else {
                    json!(format!("{v}e-{scale}")
                        .parse::<f64>()
                        .map_err(|_| limit())?)
                });
                if v == end {
                    break;
                }
                v = v.checked_add(step).ok_or_else(limit)?;
            }
        }
    }
    Ok((kind, values))
}
