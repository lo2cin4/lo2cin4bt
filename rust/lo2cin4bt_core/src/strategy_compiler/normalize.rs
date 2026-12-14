use super::{invalid, number, object, operation, positive_integer, text, truth, CompileError};
use serde_json::{json, Value};

pub(super) fn normalize(mut c: Value, intent: super::AdmissionIntent) -> Result<Value, CompileError> {
    if !c.is_object() {
        return Err(invalid("Config root must be an object"));
    }
    let cash = c["simulation"].get("cash_quantity_capability").is_some();
    let perpetual = c["simulation"].get("perpetual_execution_config").is_some();
    let weights = c["simulation"]["account"]["balance_mode"] == "portfolio_weights_v1";
    if weights {
        if cash || perpetual || c["simulation"].get("instrument_terms").is_some()
            || c["simulation"]["account"].get("starting_balance").is_none()
        {
            return Err(invalid("simulation.account.balance_mode: portfolio_weights_v1 requires explicit starting_balance and no quantity or perpetual terms"));
        }
    } else if intent == super::AdmissionIntent::NewRun {
        if cash == perpetual
            || c["simulation"]["account"]
                .get("balance_mode")
                .is_some_and(|v| v != "cash")
        {
            return Err(invalid("normalized_equity_new_run_retired: declare one cash, margin or perpetual execution contract for a new run"));
        }
        if !c["simulation"].is_object()
            || c["simulation"]
                .get("account")
                .is_some_and(|a| !a.is_object())
        {
            return Err(invalid("simulation.account must be an object"));
        }
        defaults(
            &mut c["simulation"]["account"],
            json!({"balance_mode":"cash"}),
        );
        if perpetual {
            defaults(
                &mut c["simulation"]["account"],
                json!({"account_type":"usdt_perpetual"}),
            );
        }
    }
    if c["schema_version"] != "strategy_run"
        || !["platform", "data", "universe"]
            .iter()
            .all(|k| c[k].is_object())
    {
        return Err(invalid(
            "Unsupported strategy run config; expected a canonical strategy run config.",
        ));
    }
    super::schema::validate(&c)?;
    if c["data"]["provider"].is_null() && matches!(c["data"]["source"].as_str(), Some("futu" | "ibkr")) {
        c["data"]["provider"] = c["data"]["source"].clone();
    }
    for key in [
        "factor_pipeline",
        "signals",
        "selection",
        "allocation",
        "rebalance",
        "fill_model",
        "risk",
        "parameter_domains",
        "combo_limits",
        "metricstracker",
        "statanalyser",
        "outputs",
        "metadata",
    ] {
        c[key] = json!(object(&c[key]));
    }
    if truth(&c["factor_pipeline"]) {
        return Err(invalid("factor_pipeline is retired"));
    }
    let workflow = text(&c["platform"]["workflow_id"]).trim().to_lowercase();
    c["platform"]["workflow_id"] = json!(workflow);
    let preset = text(&c["platform"]["strategy_preset_id"]).trim().to_owned();
    c["platform"]["strategy_preset_id"] = json!(preset);
    for k in ["strategy_profile_id", "strategy_mode_id"] {
        c["platform"][k] = json!(text(&c["platform"][k]).trim());
    }
    if c["data"].get("tradable_benchmark").is_some() {
        benchmark(&mut c, cash, perpetual)?;
    }
    let symbols = c["universe"]["symbols"]
        .as_array()
        .ok_or_else(|| invalid("Strategy Run Config requires universe.symbols"))?;
    let symbols: Vec<_> = symbols
        .iter()
        .map(|s| text(s).trim().to_uppercase())
        .filter(|s| !s.is_empty())
        .collect();
    if symbols.is_empty()
        || symbols
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            != symbols.len()
    {
        return Err(invalid(
            "universe.symbols must contain unique nonempty symbols",
        ));
    }
    c["universe"]["symbols"] = json!(symbols);
    if c["computed_fields"].is_null() {
        c["computed_fields"] = json!([]);
    }
    for field in c["computed_fields"]
        .as_array_mut()
        .ok_or_else(|| invalid("computed_fields must be an array"))?
    {
        let id = field["op"]
            .as_str()
            .unwrap_or_else(|| text(&field["type"]))
            .trim()
            .to_lowercase();
        let spec = operation(&id)?;
        if let Some(p) = spec["params_schema"]["properties"].as_object() {
            for (key, info) in p {
                if !(id == "indicator.rsi" && key == "smoothing") {
                    if let Some(default) = info.get("default") {
                        set_default(field, key, default.clone());
                    }
                }
            }
        }
    }
    let has_type = c["simulation"]["account"].get("account_type").is_some();
    let has_leverage = c["simulation"]["account"].get("leverage_limit").is_some();
    let prior_model = &c["simulation"]["perpetual_execution_config"];
    if perpetual {
        if prior_model["schema_version"] != "perpetual_execution_config.v2"
            || [
                "account_type",
                "base_currency",
                "balance_mode",
                "position_mode",
            ]
            .iter()
            .any(|k| c["simulation"]["account"].get(k).is_none())
        {
            return Err(invalid(
                "perpetual_config: explicit account and perpetual_execution_config.v2 required",
            ));
        }
    } else if c["data"]["provider_options"]["market_type"] == "usdt_perpetual"
        || c["simulation"]["account"]["account_type"] == "usdt_perpetual"
    {
        return Err(invalid(
            "perpetual_account_not_supported: explicit perpetual_execution_config required",
        ));
    }
    let sim = &mut c["simulation"];
    if sim.is_null() {
        *sim = json!({});
    }
    let legacy_dividends = if cash {
        cash_defaults(&mut sim["cash_quantity_capability"])?
    } else {
        false
    };
    defaults(
        &mut sim["account"],
        json!({
            "base_currency":"USD","balance_mode":if cash || perpetual {"cash"} else {"normalized_equity"},
            "starting_balance":1000000.0,"position_mode":"netting",
            "account_type":if perpetual {"usdt_perpetual"} else {"cash"},"leverage_limit":1.0,
            "dividend_reinvestment_policy":{"schema_version":"dividend_reinvestment_policy.v1","mode":"none"}
        }),
    );
    defaults(
        &mut sim["venue"],
        json!({"venue_id":"SIM","oms_type":"netting","book_type":"bar","routing":"simulated","settlement_days":0}),
    );
    defaults(
        &mut sim["clock"],
        json!({"mode":"historical_event_time","event_ordering":"event_time_then_sequence","tie_breaker":"source_then_sequence"}),
    );
    dividend_defaults(sim, legacy_dividends)?;
    let account = &mut sim["account"];
    account["base_currency"] = json!(text(&account["base_currency"]).trim().to_uppercase());
    for key in ["balance_mode", "position_mode", "account_type"] {
        account[key] = json!(text(&account[key]).trim().to_lowercase());
    }
    let balance = number(&account["starting_balance"])
        .filter(|v| *v > 0.0)
        .ok_or_else(|| invalid("simulation.account.starting_balance must be positive"))?;
    let leverage = number(&account["leverage_limit"])
        .filter(|v| *v >= 1.0)
        .ok_or_else(|| invalid("simulation.account.leverage_limit must be at least 1"))?;
    if account["account_type"] == "cash" && leverage != 1.0 {
        return Err(invalid("cash accounts require leverage_limit=1"));
    }
    account["starting_balance"] = json!(balance);
    account["leverage_limit"] = json!(leverage);
    let venue = &mut sim["venue"];
    venue["venue_id"] = json!(text(&venue["venue_id"]).trim());
    for key in ["oms_type", "book_type", "routing"] {
        venue[key] = json!(text(&venue[key]).trim().to_lowercase());
    }
    if sim["venue"]["oms_type"] != sim["account"]["position_mode"] {
        return Err(invalid(
            "simulation.account.position_mode must match venue.oms_type",
        ));
    }
    if preset == "single_asset_signal" {
        if truth(&c["platform"]["strategy_profile_id"])
            && c["platform"]["strategy_profile_id"] != "selection_timing_portfolio"
        {
            return Err(invalid(
                "single_asset_signal requires selection_timing_portfolio",
            ));
        }
        c["platform"]["strategy_profile_id"] = json!("selection_timing_portfolio");
        set_default(&mut c["risk"], "max_positions", json!(1));
        if !truth(&c["allocation"]) {
            c["allocation"] =
                json!({"method":"position_state","cash_policy":"keep_unallocated_cash"});
        }
        if c["allocation"].get("target_exposure").is_none() {
            set_default(&mut c["allocation"], "target_weight", json!(1.0));
        }
    }
    profile_defaults(&mut c);
    if !perpetual {
        execution_defaults(&mut c)?;
    }
    let gross = number(&c["risk"]["max_gross_exposure"])
        .unwrap_or(1.0)
        .max(1.0);
    let margin = truth(&c["risk"]["allow_short"]) || gross > 1.0;
    let account = &mut c["simulation"]["account"];
    if margin && !has_type {
        account["account_type"] = json!("margin");
    }
    if margin && !has_leverage {
        account["leverage_limit"] = json!(gross);
    }
    if !perpetual {
        if margin && account["account_type"] != "margin" {
            return Err(invalid(
                "Short or leveraged strategies require simulation.account.account_type=margin",
            ));
        }
        if number(&account["leverage_limit"]).unwrap_or(0.0) + 1e-12 < gross {
            return Err(invalid(
                "simulation.account.leverage_limit is below risk.max_gross_exposure",
            ));
        }
        let ratio = if account["account_type"] == "cash" {
            1.0
        } else {
            0.25
        };
        defaults(
            &mut c["fill_model"]["margin"],
            json!({"maintenance_margin_ratio":ratio}),
        );
    }
    c["allocation"]["method"] = json!(text(&c["allocation"]["method"]).trim().to_lowercase());
    if c["allocation"]["method"] == "" {
        c["allocation"].as_object_mut().unwrap().remove("method");
    }
    Ok(c)
}

fn cash_defaults(cap: &mut Value) -> Result<bool, CompileError> {
    if let Some(legacy) = cap
        .as_object_mut()
        .and_then(|m| m.remove("stock_basis_action_policy"))
    {
        if cap.get("stock_price_basis_policy").is_some()
            || cap.get("corporate_actions").is_some()
            || legacy["dividend_policy"] != "ex_date_receivable_not_spendable"
        {
            return Err(invalid("conflicting legacy stock policy"));
        }
        let mut price = object(&legacy);
        price.remove("dividend_policy");
        cap["stock_price_basis_policy"] = json!(price);
        cap["corporate_actions"] = json!({"mode":"source_required","source":"same_provider"});
    }
    let version = text(&cap["stock_price_basis_policy"]["schema_version"]);
    if matches!(
        version,
        "stock_price_basis_authoring.v1"
            | "stock_price_basis_authoring.v2"
            | "stock_price_basis_policy.v2"
            | "stock_price_basis_policy.v3"
    ) {
        let scale = cap["quantity_scale"]
            .as_u64()
            .filter(|n| *n <= 9)
            .ok_or_else(|| {
                invalid("stock whole-share quantity_scale must be an integer from 0 to 9")
            })?;
        let share = 10_u64.pow(scale as u32);
        set_default(cap, "quantity_increment", json!(share));
        if cap["quantity_increment"]
            .as_u64()
            .is_none_or(|n| n < share || n % share != 0)
        {
            return Err(invalid(
                "stock quantity_increment must be a whole-share multiple",
            ));
        }
    }
    let mut legacy_dividends = false;
    if cap.get("stock_price_basis_policy").is_some() {
        if let Some(actions) = cap.get("corporate_actions") {
            let source_required = json!({"mode":"source_required","source":"same_provider"});
            if actions == &source_required || actions == &json!({"mode":"disabled"}) {
                legacy_dividends = actions == &source_required;
                cap["corporate_actions"] = json!({"schema_version":"corporate_action_policy.v2","event_clock_policy":"ex_date_open_assumed",
                    "dividends":if actions == &source_required {source_required} else {json!({"mode":"not_modeled"})},
                    "splits":{"mode":"verified_none","source":"same_provider"}});
            }
        }
    }
    Ok(legacy_dividends)
}

fn dividend_defaults(sim: &mut Value, legacy: bool) -> Result<(), CompileError> {
    let cap = &sim["cash_quantity_capability"];
    let margin = cap["schema_version"] == "cash_quantity_execution.v5";
    let common = &cap["corporate_actions"];
    let required = std::iter::once(common)
        .chain(
            cap["instrument_policies"]
                .as_object()
                .into_iter()
                .flat_map(|p| p.values())
                .map(|p| p.get("corporate_actions").unwrap_or(common)),
        )
        .any(|actions| {
            actions["dividends"]["mode"] == "source_required"
                || actions["mode"] == "source_required"
        });
    let account = &mut sim["account"];
    if legacy && account.get("dividend_settlement_policy").is_none() {
        account["dividend_settlement_policy"] = json!({"schema_version":"dividend_settlement_policy.v2",
            "kind":"simulated_after_ex_date","delay_calendar_days":30});
        account["dividend_settlement_provenance"] = json!("legacy_default_materialized");
    }
    if account["dividend_settlement_policy"]["schema_version"] == "simulated_dividend_settlement.v1"
    {
        let p = &account["dividend_settlement_policy"];
        let days = p["delay_calendar_days"].clone();
        if !legacy
            || *p
                != json!({"schema_version":"simulated_dividend_settlement.v1","kind":"ex_date_calendar_delay",
            "session_rule":"first_available_session_open_on_or_after_due","settlement_source":"simulation_policy_not_provider_payment",
            "delay_calendar_days":days})
        {
            return Err(invalid(
                "invalid explicit legacy dividend settlement policy",
            ));
        }
        account["dividend_settlement_policy"] = json!({"schema_version":"dividend_settlement_policy.v2",
            "kind":"simulated_after_ex_date","delay_calendar_days":days});
        account["dividend_settlement_provenance"] = json!("legacy_explicit_converted");
    }
    if required != account.get("dividend_settlement_policy").is_some() {
        return Err(invalid(if required {
            "source_required dividends require explicit settlement policy"
        } else {
            "not_modeled dividends cannot settle"
        }));
    }
    if let Some(p) = account.get("dividend_settlement_policy") {
        let only = p
            == &json!({"schema_version":"dividend_settlement_policy.v2","kind":"receivable_only"});
        let delayed = p["delay_calendar_days"]
            .as_u64()
            .is_some_and(|n| (1..=3660).contains(&n))
            && *p
                == json!({"schema_version":"dividend_settlement_policy.v2","kind":"simulated_after_ex_date",
            "delay_calendar_days":p["delay_calendar_days"]});
        if !(only || delayed)
            || !(account["account_type"] == "cash" || margin && account["account_type"] == "margin")
        {
            return Err(invalid("invalid dividend_settlement_policy.v2"));
        }
        set_default(account, "dividend_settlement_provenance", json!("explicit"));
    }
    if account["dividend_reinvestment_policy"]["mode"] == "simulated_same_asset"
        && (!required
            || account["account_type"] != "cash"
            || account["dividend_settlement_policy"]["kind"] != "simulated_after_ex_date")
    {
        return Err(invalid("simulated_same_asset requires cash source_required dividends and simulated_after_ex_date settlement"));
    }
    Ok(())
}

fn profile_defaults(c: &mut Value) {
    if !matches!(
        text(&c["platform"]["strategy_profile_id"]),
        "selection_timing_portfolio" | "rotation_portfolio"
    ) {
        return;
    }
    if truth(&c["selection"]) {
        let mut top = positive_integer(&c["selection"]["top_n"]);
        let long_short = positive_integer(&c["selection"]["long_top_n"])
            .zip(positive_integer(&c["selection"]["short_bottom_n"]));
        let max = positive_integer(&c["risk"]["max_positions"]);
        let reference = c["selection"].get("reference_subset").is_some();
        let second = positive_integer(&c["selection"]["second_rank"]["top_n"]);
        let percent = ["top_pct","long_top_pct","short_bottom_pct"].iter().any(|k| c["selection"].get(k).is_some());
        let custom = crate::cross_sectional::new_method(text(&c["allocation"]["method"])) || second.is_some();
        if reference || percent || second.is_some() {
            if max.is_none() {
                let count = c["universe"]["symbols"].as_array().map_or(0, Vec::len) as u64;
                c["risk"]["max_positions"] = json!(top.zip(second).map_or(count, |(a,b)| a.saturating_add(b).min(count)));
            }
        } else if let Some((l, s)) = long_short {
            if max.is_none() {
                c["risk"]["max_positions"] = json!(l.saturating_add(s));
            }
        } else if top.is_none() && max.is_some() && c["selection"]["top_pct"].is_null() {
            top = max;
            c["selection"]["top_n"] = json!(top);
        } else if max.is_none() && top.is_some() {
            c["risk"]["max_positions"] = json!(top);
        }
        if !reference {
            set_default(&mut c["selection"], "rank_order", json!("desc"));
        }
        if custom || reference || percent {
            let gross = number(&c["risk"]["max_gross_exposure"]).unwrap_or(1.0);
            set_default(&mut c["allocation"], "position_limit", json!(gross));
        }
        if !truth(&c["allocation"]["method"]) {
            c["allocation"]["method"] = json!("equal_weight");
        }
        set_default(
            &mut c["allocation"],
            "cash_policy",
            json!("keep_unallocated_cash"),
        );
        if c["allocation"]["position_limit"].is_null() || c["allocation"]["position_limit"] == "" {
            let limit = long_short
                .map(|(l, s)| {
                    (number(&c["allocation"]["long_gross_exposure"]).unwrap_or(0.0) / l as f64).max(
                        number(&c["allocation"]["short_gross_exposure"]).unwrap_or(0.0) / s as f64,
                    )
                })
                .or_else(|| top.map(|v| 1.0 / v as f64));
            if let Some(v) = limit {
                c["allocation"]["position_limit"] = json!(v);
            }
        }
        if !truth(&c["rebalance"]["trigger"]) {
            c["rebalance"]["trigger"] = json!({"op":"calendar.every_session"});
        }
    } else if ["entry", "exit", "position_decision"]
        .iter()
        .any(|key| truth(&c["signals"][key]))
    {
        if !truth(&c["allocation"]["method"]) {
            c["allocation"]["method"] = json!("position_state");
        }
        if truth(&c["signals"]["position_decision"]) {
            let short = c["signals"]["position_decision"]["kind"] != "long_flat";
            defaults(
                &mut c["allocation"],
                json!({"long_weight":1.0,"flat_weight":0.0}),
            );
            if short {
                set_default(&mut c["allocation"], "short_weight", json!(-1.0));
            }
        } else if c["allocation"].get("target_exposure").is_none() {
            set_default(&mut c["allocation"], "target_weight", json!(1.0));
        }
    }
}

fn execution_defaults(c: &mut Value) -> Result<(), CompileError> {
    let fill = &mut c["fill_model"];
    defaults(
        fill,
        json!({"timing":"signal_close_for_next_bar","price":"close_to_close","min_order_delta":1e-12,
        "time_in_force":"gtc","atomic_batch":false}),
    );
    defaults(
        &mut fill["cost"],
        json!({"transaction_cost":0.001,"slippage":0.0,"short_borrow_rate_annual":0.0,"borrow_day_count":252}),
    );
    defaults(&mut fill["liquidity"], json!({"max_fill_fraction":1.0}));
    defaults(
        &mut fill["position_policy"],
        json!({"on_entry_signal_while_holding":"ignore_new_signal"}),
    );
    fill["baseline_weights"] = json!(fill["actions"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|a| text(&a["signal"]).trim().eq_ignore_ascii_case("rebalance"))
        .map(|a| object(&a["weights"])
            .into_iter()
            .map(|(k, v)| Ok((
                k,
                json!(number(&v).ok_or_else(|| invalid("invalid baseline weight"))?)
            )))
            .collect::<Result<serde_json::Map<_, _>, CompileError>>())
        .transpose()?
        .unwrap_or_default());
    let risk = &mut c["risk"];
    if !truth(&risk["long_short"]) {
        risk["long_short"] = json!("long_only");
    }
    set_default(risk, "allow_short", json!(false));
    if risk["max_gross_exposure"].is_null() || risk["max_gross_exposure"] == "" {
        risk["max_gross_exposure"] = json!(1.0);
    }
    let gate = text(&risk["gate_action"]).trim().to_lowercase();
    if !gate.is_empty() {
        risk["gate_action"] = json!(gate);
    }
    if gate.is_empty()
        && ["max_daily_loss", "max_drawdown"]
            .iter()
            .any(|k| !risk[k].is_null() && risk[k] != "")
    {
        risk["gate_action"] = json!("flatten");
    }
    if gate == "reduce_exposure" {
        set_default(risk, "reduce_exposure_factor", json!(0.5));
        risk["reduce_exposure_factor"] = json!(number(&risk["reduce_exposure_factor"])
            .filter(|f| *f > 0.0 && *f <= 1.0)
            .ok_or_else(|| invalid("invalid risk.reduce_exposure_factor"))?);
    }
    let gross = number(&risk["max_gross_exposure"])
        .ok_or_else(|| invalid("invalid risk.max_gross_exposure"))?;
    for key in ["entry", "exit"] {
        if text(&c["signals"][key]["op"])
            .trim()
            .eq_ignore_ascii_case("calendar.nth_weekday_of_month")
        {
            set_default(
                &mut c["signals"][key],
                "months",
                json!((1..=12).collect::<Vec<_>>()),
            );
        }
    }
    let method = text(&c["allocation"]["method"]).trim().to_lowercase();
    if method == "equal_weight" || crate::cross_sectional::new_method(&method) {
        defaults(
            &mut c["allocation"],
            json!({"long_gross_exposure":gross,"short_gross_exposure":0.0}),
        );
    } else if method == "position_state" && !truth(&c["signals"]["position_decision"])
        && c["allocation"].get("target_exposure").is_none()
    {
        set_default(&mut c["allocation"], "target_weight", json!(gross));
        let weight = number(&c["allocation"]["target_weight"])
            .ok_or_else(|| invalid("invalid allocation.target_weight"))?;
        set_default(&mut c["signals"], "target_weight", json!(weight));
    }
    Ok(())
}

fn benchmark(c: &mut Value, cash: bool, perpetual: bool) -> Result<(), CompileError> {
    let b = c["data"]
        .as_object_mut()
        .unwrap()
        .remove("tradable_benchmark")
        .unwrap();
    let fields = object(&b);
    let weights = object(&b["weights"]);
    let symbols = c["universe"]["symbols"].as_array().unwrap();
    let policy = text(&b["execution_policy"]);
    let fully_invested = |strict: bool| {
        !weights.is_empty()
            && weights.values().all(|v| {
                v.as_f64()
                    .is_some_and(|w| if strict { w > 0.0 } else { w >= 0.0 })
            })
            && (weights.values().filter_map(Value::as_f64).sum::<f64>() - 1.0).abs() <= 1e-12
    };
    let valid = if fields.contains_key("execution_policy") {
        fields.len() == 3
            && (policy == "first_eligible_open.v1"
                || cash && matches!(policy, "first_session_close.v1" | "first_eligible_close.v1"))
            && fully_invested(false)
    } else {
        matches!(
            text(&c["platform"]["workflow_id"]),
            "single_backtest" | "parameter_matrix"
        ) && matches!(
            text(&c["platform"]["strategy_profile_id"]),
            "selection_timing_portfolio" | "allocation_portfolio"
        ) && (cash || perpetual)
            && if symbols.len() > 1 {
                cash && c["allocation"]["method"] == "fixed_weights"
                    && fully_invested(true)
                    && weights.len() == symbols.len()
                    && symbols.iter().all(|v| weights.contains_key(text(v)))
            } else {
                !fields.contains_key("weights")
            }
    };
    if b["kind"] != "buy_and_hold"
        || !valid
        || fields
            .keys()
            .any(|k| !matches!(k.as_str(), "kind" | "weights" | "execution_policy"))
    {
        return Err(invalid("tradable_benchmark: unsupported declaration"));
    }
    Ok(())
}

fn defaults(target: &mut Value, entries: Value) {
    for (key, value) in object(&entries) {
        set_default(target, &key, value);
    }
}

fn set_default(target: &mut Value, key: &str, value: Value) {
    if target.is_null() {
        *target = json!({});
    }
    target
        .as_object_mut()
        .expect("validated strategy object")
        .entry(key)
        .or_insert(value);
}
