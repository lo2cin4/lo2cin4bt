//! Discovery only. The registry describes operations, the authority admits
//! usage sites, and native preflight still validates each complete request.
use super::{AUTHORITY, REGISTRY};
use serde_json::{json, Value};

pub(super) fn blocks() -> Vec<Value> {
    let sites = AUTHORITY["operation_usage_capabilities"]["pairs_by_usage_site"]
        .as_object()
        .expect("operation usage authority");
    let mut blocks = Vec::new();
    for op in REGISTRY["ops"].as_array().expect("operation registry") {
        let id = op["canonical_id"].as_str().unwrap();
        let admitted: Vec<_> = sites
            .iter()
            .filter_map(|(site, ids)| {
                ids.as_array()?
                    .contains(&op["canonical_id"])
                    .then_some(site)
            })
            .collect();
        let mut block = json!({
            "id":id, "name":op["docs"]["display_name"], "kind":op["block_kind"],
            "aliases":op["aliases"], "usage_sites":admitted,
            "params_schema":op["params_schema"], "output":op["output_shape"],
            "availability":op["temporal_metadata"]["availability_time"],
            "earliest_trade":op["temporal_metadata"]["earliest_trade_time"],
            "warnings":op["safety_warnings"]
        });
        match id {
            "cross_asset.ratio" => block["description"] = json!("Divide the numerator by the denominator on each bar. Both symbols must be in the universe. All symbols receive the same ratio. A nonpositive denominator yields a missing value."),
            "cross_asset.spread" => block["description"] = json!("Subtract the right symbol's value from the left on each bar. Both symbols must be in the universe. All symbols receive the same spread."),
            "indicator.formula" => {
                block["description"] = json!("Use one inline expression or a definition under workspace/indicators/custom/. Bind the name in signals or allocation.signal_field.");
            }
            "data.panel_pit" => block["description"] = json!("Pin panel_pit.v1 by SHA-256. Only eligible revisions available by the official close can enter the ranking."),
            "execution.overlapping_tranches" => block["description"] = json!("Use allocation.method = event_tranches with stock margin v5. Each event enters after availability and exits on the inclusive Nth close."),
            "cost_model.liquidity_impact" => block["description"] = json!("Replaces fixed slippage on scheduled daily orders in cash v4 or stock margin v5."),
            "rebalance.partial_adjustment_rate" => block["description"] = json!("Monthly adjustment from drifted to target weights, including initial entry. Omit adjustment_fraction and initial_entry."),
            "position.hold_sessions" => block["description"] = json!("Use with stateful at the next open. Choose ignore_new_signal or extend_hold."),
            _ => {}
        }
        if op["block_kind"] == "strategy_template" {
            block["path"] = op["implementation"]["path"].clone();
            block["surface"] = json!("template");
        } else {
            block["surface"] = json!("operation");
            let (path, fragment) = sample(id, &op["params_schema"]["properties"]);
            block["path"] = json!(path);
            block["fragment"] = fragment;
        }
        blocks.push(block);
    }
    // These contracts describe configuration fields or result views. They
    // are deliberately absent from the engine's required_operations enum.
    blocks.extend([
        contract("FirstBreakout","First breakout","首次突破","allocation",
            "Use one named formula on the reference or omit signal_field and computed fields for close. Pair index_candles or spot_klines with spot_klines, or use adjusted_stock and simple_yield on a common calendar. Requires portfolio_weights_v1 and pinned daily_inputs.",
            json!({"method":"fixed_expiry_breakout","version":1,"reference":"BBB","asset":"AAA","signal_field":"edge","lookback_sessions":20,"research_delay_bars":1,"wait_bars":0,"hold_bars":5})),
        contract("FixedExpiry","Fixed expiry","固定持有期","allocation",
            "Use with FirstBreakout. Enter at the next open after the delay and wait. Exit after hold_bars at open. Further hits do not extend expiry.",
            json!({"method":"fixed_expiry_breakout","version":1,"reference":"BBB","asset":"AAA","lookback_sessions":20,"research_delay_bars":1,"wait_bars":0,"hold_bars":5})),
        contract("ACT/360","Synthetic yield proxy","合成收益率代理","data.daily_inputs.series.<symbol>",
            "Use a pinned percentage-rate CSV with observation_date and field. Positive session lag and explicit forward fill are research assumptions. Use with periodic_weights or fixed_expiry_breakout.",
            json!({"kind":"simple_yield","source":{"file":"workspace/datasets/rate.csv","sha256":"<sha256>"},"field":"RATE","history_start":"2023-12-26","lag_sessions":1,"initial_level":100,"day_count":"act_360","missing":"forward_fill"})),
        contract("data.daily_inputs","Pinned daily sources","鎖定版本的日線資料","data.daily_inputs",
            "Use csv, cold_start, calendar.every_session and a next-open set_target_weights action. Replace file paths and hashes. The index is signal-only.",
            json!({"version":1,"availability":"research_assumption","series":{
                "AAA":{"kind":"spot_klines","files":[{"file":"workspace/datasets/spot.json","sha256":"<sha256>"}]},
                "BBB":{"kind":"index_candles","files":[{"file":"workspace/datasets/index.json","sha256":"<sha256>"}]}}})),
        contract("portfolio_weights_v1","Portfolio weights","投資組合權重","simulation.account",
            "Unleveraged long-only cash. Use calendar_event_portfolio with single_backtest or parameter_matrix and periodic_weights, fixed_expiry_breakout, inverse_volatility or calendar_event_overlay.",
            json!({"balance_mode":"portfolio_weights_v1","account_type":"cash","leverage_limit":1,"starting_balance":100000})),
        contract("periodic_weights","Periodic weights","定期配置","allocation",
            "Use adjusted_stock or simple_yield with portfolio_weights_v1. Weights must be positive and sum to one. Period is month or year.",
            json!({"method":"periodic_weights","version":1,"period":"month","weights":{"AAA":0.6,"BBB":0.4}})),
        contract("stateful","Stateful entry and exit","按持倉狀態進出場","signals",
            "Single-asset cash at the next open. Evaluate entry when flat and exit while holding. Define edge first.",
            json!({"conflict_policy":"stateful","entry":{"field":"edge","op":"gt","value":0},"exit":{"field":"edge","op":"le","value":0}})),
        contract("min_hold_sessions","Minimum hold from entry","從成交日起計的最短持有期","fill_model.position_policy",
            "Count the actual entry fill session as one. Use daily execution sessions.",
            json!({"min_hold_sessions":3,"on_entry_signal_while_holding":"ignore_new_signal"})),
        contract("target_exposure","Fractional target exposure","目標持倉比例","allocation",
            "Use a fraction in (0,1] with position_state. Omit target_weight.",
            json!({"method":"position_state","target_exposure":0.5})),
        contract("weekly_to_daily","Weekly decisions on daily bars","週線決策與日線執行","data.bar_time.streams[]",
            "Bind decision_stream_id to weekly and execution_stream_id to its daily parent. Reuse the parent's timestamp_semantics. Omit partial weeks.",
            json!({"stream_id":"weekly","role":"decision","source":{"kind":"derived","parent_stream_id":"execution_daily","aggregation_engine":"shared_rust","empty_bar_policy":"omit","partial_first_bar_policy":"omit","partial_final_bar_policy":"omit"},
            "timestamp_semantics":{"timestamp_convention":"bar_close","interval_boundary":"left_open_right_closed","bar_open_time_column":"bar_open_timestamp","bar_close_time_column":"bar_close_timestamp","available_time_column":"available_timestamp","session_label_column":"session_label","availability_policy":"bar_close"},
            "bar_spec":{"aggregation":"time","step":1,"unit":"week","price_type":"last","alignment":"calendar_period_start"}})),
        contract("extend_hold","Extend without pyramiding","延長持有期而不加倉","fill_model.position_policy",
            "Requires stateful and position.hold_sessions. A new entry signal restarts the timer without buying more shares.",
            json!({"on_entry_signal_while_holding":"extend_hold"})),
        contract("two_sided_percentage","Two-sided percentage selection","多空兩端百分比選股","selection",
            "Rank eligible finite scores and choose floor, round or ceil with an admitted long/short account.",
            json!({"rank_by":"close","long_top_pct":0.2,"short_bottom_pct":0.2,"rounding":"floor"})),
        contract("force_rebalance_on_unchanged_membership","Restore equal weights at quarter start","季初恢復等權配置","rebalance",
            "Use equal_weight on a scheduled rank portfolio. Rebalance even if membership is unchanged.",
            json!({"trigger":{"op":"calendar.quarter_start"},"force_rebalance_on_unchanged_membership":true})),
        contract("XBSP","Brazil B3 calendar","巴西 B3 交易日曆","data.bar_time.session_model",
            "Use official exchange sessions and the matching IANA timezone.",
            json!({"calendar_id":"XBSP","timezone":"America/Sao_Paulo"})),
        json!({"id":"composition_correlation_matrix.v1","name":"Strategy correlation matrix and diversification diagnostics",
            "zh":"策略相關矩陣與分散風險分析","kind":"diagnostic","surface":"result",
            "path":"GET /api/app/compositions/{run_id} → correlation_matrix",
            "description":"Saved compositions of 2 to 32 compatible strategies. Undefined correlations are null.",
            "fields":["pearson","spearman","drawdown","overlap_return_count","valid_pair_count","average_pairwise_correlation",
            "min_pairwise_correlation","max_pairwise_correlation","diversification_ratio","effective_strategy_count"]}),
    ]);
    blocks
}

fn contract(
    id: &str,
    name: &str,
    zh: &str,
    path: &str,
    description: &str,
    fragment: Value,
) -> Value {
    json!({"id":id,"name":name,"zh":zh,"kind":"contract","surface":"configuration",
        "path":path,"description":description,"fragment":fragment})
}

// Fragments are examples at the indicated JSON path, never complete configs.
fn sample(id: &str, props: &Value) -> (&'static str, Value) {
    match id {
        "cross_asset.ratio" => (
            "computed_fields[]",
            json!({"name":"xly_xlp_ratio","op":id,"numerator_symbol":"XLY","denominator_symbol":"XLP","field":"close"}),
        ),
        "cross_asset.spread" => (
            "computed_fields[]",
            json!({"name":"xly_xlp_spread","op":id,"left_symbol":"XLY","right_symbol":"XLP","field":"close"}),
        ),
        "data.panel_pit" => (
            "data.panel_pit",
            json!({"path":"workspace/datasets/panel.json","sha256":"<sha256>","fields":{"pit_eps":"eps"}}),
        ),
        "execution.overlapping_tranches" => (
            "execution.overlapping_tranches",
            json!({"tranche_hold_sessions":4,"events":[{"tranche_id":"a","available_at":"2025-06-24T13:29:59Z","symbol":"AAA","direction":"long","shares":10}]}),
        ),
        "cost_model.liquidity_impact" => (
            "cost_model.liquidity_impact",
            json!({"base_bps":1,"impact_coeff":1000,"cap_bps":100,"lookback_sessions":20}),
        ),
        "rebalance.partial_adjustment_rate" => ("rebalance.partial_adjustment_rate", json!(0.5)),
        "selection.reference_subset" => (
            "selection.reference_subset",
            json!({"symbols":["AAA","BBB"],"quantiles":2,"long_bucket":2}),
        ),
        "selection.second_rank" => (
            "selection.second_rank",
            json!({"rank_by":"volume","rank_order":"desc","top_n":2,"share":0.5}),
        ),
        "allocation.market_cap" => (
            "allocation",
            json!({"method":"market_cap","market_cap_field":"pit_market_cap","lag_sessions":1}),
        ),
        "allocation.score_proportional" => ("allocation", json!({"method":"score_proportional"})),
        "allocation.capped_inverse_volatility" => (
            "allocation",
            json!({"method":"capped_inverse_volatility","max_weight":0.2,"lookback_days":60}),
        ),
        "allocation.ledoit_wolf_max_sharpe" => (
            "allocation",
            json!({"method":"ledoit_wolf_max_sharpe","max_weight":0.2,"lookback_days":504,"min_assets":5,"min_observations":20,"risk_free_field":"risk_free","annualization_days":252}),
        ),
        "position.hold_sessions" => ("signals.exit", json!({"op":id,"sessions":5})),
        "session.same_session_close" => ("signals.exit", json!({"op":id})),
        "target.event_window" => (
            "rebalance.event_window",
            json!({"op":id,"exit_anchor":"month_end","missing":"require_all_inputs","target":{"weights":{"AAA":1}}}),
        ),
        "target.change" => ("rebalance.trigger", json!({"op":id})),
        "and" | "or" => (
            "signals.entry",
            json!({"op":id,"nodes":[{"field":"close","op":"gt","value":100},{"field":"volume","op":"gt","value":0}]}),
        ),
        "not" => (
            "signals.entry",
            json!({"not":{"field":"close","op":"le","value":100}}),
        ),
        "eq" | "ne" | "gt" | "lt" | "ge" | "le" | "cross_up" | "cross_down" => (
            "signals.entry",
            json!({"field":"close","op":id,"value":100}),
        ),
        _ if id.starts_with("calendar.") => {
            let mut trigger = json!({"op":id});
            for (name, value) in [
                ("dates", json!(["2025-06-24"])),
                ("months", json!([1, 4, 7, 10])),
                ("ordinal", json!(1)),
                ("weekday", json!("monday")),
                ("offset_sessions", json!(-1)),
            ] {
                if props.get(name).is_some() {
                    trigger[name] = value;
                }
            }
            ("rebalance.trigger", trigger)
        }
        "indicator.formula" => (
            "computed_fields[]",
            json!({"name":"edge","type":"formula","expression":"close - sma(close, 20)"}),
        ),
        _ => {
            let mut field = json!({"name":"feature","op":id});
            for (key, spec) in props.as_object().into_iter().flatten() {
                if let Some(value) = spec.get("default").or_else(|| spec.get("const")) {
                    field[key] = value.clone();
                }
            }
            if props.get("source").is_some() {
                field["source"] = json!("close");
            }
            if props.get("period").is_some() {
                field["period"] = if id == "return.period_to_date" {
                    json!("month")
                } else {
                    json!(14)
                };
            }
            match id {
                "indicator.calendar_return" => {
                    field["sampling"] = json!("month_end");
                    field["start_lag"] = json!(12);
                    field["end_lag"] = json!(1);
                }
                "math.clip" => {
                    field["lower"] = json!(0);
                    field["upper"] = json!(1);
                }
                "transform.where" => {
                    field["condition"] = json!("gt");
                    field["value"] = json!(100);
                    field["true_value"] = json!(1);
                    field["false_value"] = json!(0);
                }
                "rolling.correlation" => field["right_source"] = json!("volume"),
                _ if props.get("value").is_some() => field["value"] = json!(1),
                _ => {}
            }
            ("computed_fields[]", field)
        }
    }
}
