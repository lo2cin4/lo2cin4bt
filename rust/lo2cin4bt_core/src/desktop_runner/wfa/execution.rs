use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;

use arrow_array::StringArray;
use chrono::{Months, NaiveDate, TimeDelta};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::de::{IgnoredAny, MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};

use super::{checkpoint, mode};
use crate::engine_request::EngineRequestV2;
use crate::engine_runtime::{
    execute_engine_request_v3_with_callbacks, EngineRequestExecutionV3Input,
};
use crate::metrics::{run_metrics_batch, MetricsBatchInput};
use crate::wfa_planner::{self, Timeline};
use crate::MarketDataBundleV3;

pub(super) struct Options {
    pub parameters: Vec<BTreeMap<String, Value>>,
    pub time_unit: usize,
    pub risk_free_rate: f64,
    objectives: Vec<String>,
    fixed: bool,
    constraints: Value,
    acceptance: Value,
}

#[derive(Deserialize)]
struct DomainOrder {
    #[serde(default, deserialize_with = "domain_names")]
    parameter_domains: Vec<String>,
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

fn number(value: &Value) -> Option<f64> {
    value
        .as_f64()
        .or_else(|| value.as_str()?.trim().parse().ok())
        .filter(|value| value.is_finite())
}

fn flag(value: &Value, default: bool) -> bool {
    match value {
        Value::Bool(value) => *value,
        Value::Number(_) => number(value).is_some_and(|n| n != 0.0),
        Value::String(_) => match mode(value).as_str() {
            "true" | "1" | "yes" | "y" | "on" => true,
            "false" | "0" | "no" | "n" | "off" => false,
            _ => default,
        },
        _ => default,
    }
}

impl Options {
    pub(super) fn snapshot_wrapper(&self, raw: &Value) -> Value {
        let mut wrapper = raw.clone();
        wrapper["platform"]["workflow_id"] = json!(mode(&raw["platform"]["workflow_id"]));
        for key in ["optimizer", "acceptance", "outputs"] {
            if !wrapper[key].is_object() {
                wrapper[key] = json!({});
            }
        }
        wrapper["optimizer"]["type"] = json!("grid");
        wrapper["optimizer"]["objectives"] = json!(self.objectives);
        let primary = raw["optimizer"]["primary_objective"].as_str().map_or_else(
            || self.objectives[0].clone(),
            |value| value.trim().to_ascii_lowercase(),
        );
        wrapper["optimizer"]["primary_objective"] = json!(primary);
        for (key, default) in [
            ("selected_optimum", true),
            ("candidate_diagnostics", true),
            ("window_backtests", false),
        ] {
            if wrapper["outputs"].get(key).is_none() {
                wrapper["outputs"][key] = json!(default);
            }
        }
        wrapper
    }

    pub(super) fn new(
        config: &Value,
        strategy: &Value,
        raw: &Value,
        bytes: &[u8],
    ) -> Result<Self, String> {
        if flag(&config["outputs"]["window_backtests"], false) {
            return Err("Linked window backtest publication requires the worker".into());
        }
        if !strategy["data"]["evaluation_policy"].is_null() {
            return Err("Explicit WFA scoring policy requires the worker".into());
        }
        let ordered: DomainOrder =
            serde_json::from_slice(bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes))
                .map_err(|error| error.to_string())?;
        let domains = strategy["parameter_domains"]
            .as_object()
            .ok_or("Missing parameter domains")?;
        if ordered.parameter_domains.len() != domains.len() {
            return Err("Missing declared parameter domain order".into());
        }
        let mut parameters = vec![BTreeMap::new()];
        for name in ordered.parameter_domains {
            let (_, values) = crate::strategy_compiler::axis(&domains[&name])
                .map_err(|error| error.to_string())?;
            if values.is_empty() || parameters.len().saturating_mul(values.len()) > 100_000 {
                return Err("WFA grid is empty or exceeds the native candidate limit".into());
            }
            parameters = parameters
                .into_iter()
                .flat_map(|params| {
                    let name = &name;
                    values.iter().map(move |value| {
                        let mut row = params.clone();
                        row.insert(name.clone(), value.clone());
                        row
                    })
                })
                .collect();
        }
        let fixed = strategy["platform"]["workflow_id"] == "rolling_validation";
        if fixed && parameters.len() != 1 {
            return Err("Rolling validation requires exactly one configured policy".into());
        }
        let optimizer = &config["optimizer"];
        let objectives = optimizer
            .get("objectives")
            .or_else(|| config.get("objectives"));
        let objectives = match objectives {
            Some(Value::Array(values)) => values.iter().map(mode).collect(),
            Some(value) => vec![mode(value)],
            None => vec!["sharpe".to_owned()],
        };
        if objectives.iter().collect::<HashSet<_>>().len() != objectives.len() {
            return Err("WFA objectives must be unique".into());
        }
        let constraints = optimizer
            .get("selection_constraints")
            .filter(|v| v.is_object())
            .unwrap_or(&config["selection_constraints"]);
        let constraint_enabled = flag(
            &constraints["enabled"],
            constraints.as_object().is_some_and(|v| !v.is_empty()),
        );
        let bound = |key: &str| number(&constraints[key]).unwrap_or_default().max(0.0);
        let constraints = json!({
            "enabled":constraint_enabled,
            "min_is_active_rebalances":bound("min_is_active_rebalances").trunc(),
            "min_is_exposure_ratio":bound("min_is_exposure_ratio"),
            "min_is_nonzero_return_days":bound("min_is_nonzero_return_days").trunc(),
            "max_lookback_fraction_of_train": number(&constraints["max_lookback_fraction_of_train"])
                .unwrap_or_else(|| bound("max_lookback_fraction")).max(0.0),
        });
        let provider = mode(&raw["data"]["provider"]);
        let calendar = mode(&raw["data"]["calendar"]);
        let crypto = matches!(
            provider.as_str(),
            "binance" | "coinbase" | "crypto" | "ccxt"
        ) || matches!(
            calendar.as_str(),
            "crypto" | "crypto_24_7" | "24/7" | "24x7"
        ) || raw["universe"]["symbols"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|symbol| {
                let symbol = mode(symbol).replace('-', "");
                let suffixes = ["btc", "eth", "usdt", "usdc"];
                suffixes.iter().any(|suffix| symbol.ends_with(suffix))
                    && suffixes.iter().any(|suffix| symbol.contains(suffix))
            });
        let metrics = &raw["metricstracker"];
        let time_unit =
            number(&metrics["time_unit"]).unwrap_or(if crypto { 365.0 } else { 252.0 }) as usize;
        if time_unit == 0 {
            return Err("WFA annualization requires a positive time_unit".into());
        }
        let mut risk_free_rate = number(&metrics["risk_free_rate"]).unwrap_or(0.04);
        if risk_free_rate > 1.0 {
            risk_free_rate /= 100.0;
        }

        let acceptance = &config["acceptance"];
        for key in ["min_oos_sharpe", "min_oos_calmar", "min_oos_is_ratio"] {
            if acceptance.get(key).is_some() && number(&acceptance[key]).is_none() {
                return Err(format!("Invalid WFA acceptance threshold {key}"));
            }
        }
        let acceptance = json!({
            "min_oos_sharpe":number(&acceptance["min_oos_sharpe"]).unwrap_or(0.0),
            "min_oos_calmar":number(&acceptance["min_oos_calmar"]).unwrap_or(0.0),
            "min_oos_is_ratio":number(&acceptance["min_oos_is_ratio"]).unwrap_or(0.7),
            "require_positive_oos":flag(&acceptance["require_positive_oos"], true),
            "stability_penalty_weight":number(&acceptance["stability_penalty_weight"]).unwrap_or(0.25),
            "drawdown_penalty_weight":number(&acceptance["drawdown_penalty_weight"]).unwrap_or(0.25),
        });
        Ok(Self {
            parameters,
            time_unit,
            risk_free_rate,
            objectives,
            fixed,
            constraints,
            acceptance,
        })
    }

    fn metrics(&self, candidate: &str, rows: &[Value]) -> Result<(Value, Value), String> {
        let equity = rows
            .iter()
            .map(|row| number(&row["Equity_value"]).ok_or("Missing equity"))
            .collect::<Result<Vec<_>, _>>()?;
        let session_labels = rows
            .iter()
            .map(|row| {
                row["Session_label"]
                    .as_str()
                    .map(str::to_owned)
                    .ok_or("Missing equity session label")
            })
            .collect::<Result<Vec<_>, _>>()?;
        let optional = |key: &str| rows.iter().map(|row| number(&row[key])).collect();
        let count = equity.len();
        let result = run_metrics_batch(MetricsBatchInput {
            time_unit: self.time_unit,
            risk_free_rate: self.risk_free_rate,
            backtest_ids: vec![candidate.to_owned()],
            bah_equity: equity.clone(),
            equity,
            session_labels,
            close: vec![],
            trade_actions: optional("Trade_action"),
            trade_returns: optional("Trade_return"),
            position_size: optional("Position_size"),
            group_start: vec![0],
            group_end: vec![count],
        })
        .map_err(|error| error.to_string())?;
        let row = &result.metrics[0];
        Ok((
            json!({
                "sharpe":row.sharpe, "calmar":row.calmar, "total_return":row.total_return,
                "cagr":row.annualized_return, "max_drawdown":row.max_drawdown, "trade_count":row.trade_count,
            }),
            json!(result.annualization),
        ))
    }

    fn verdict(&self, objective: &str, train: &Value, test: &Value) -> Value {
        let mut reasons = Vec::new();
        let is = number(&train[objective]);
        let oos = number(&test[objective]);
        let label = match objective {
            "sharpe" => "Sharpe",
            "calmar" => "Calmar",
            _ => "Total Return",
        };
        let mut accepted = is.is_some() && oos.is_some();
        if is.is_none() {
            reasons.push(format!("IS {label} is unavailable"));
        }
        if oos.is_none() {
            reasons.push(format!("OOS {label} is unavailable"));
        }
        let threshold = number(&self.acceptance[format!("min_oos_{objective}")]);
        if let Some((value, minimum)) = oos.zip(threshold) {
            if value <= minimum {
                accepted = false;
                reasons.push(format!("OOS {label} <= {minimum}"));
            }
        } else if objective == "total_return"
            && self.acceptance["require_positive_oos"] == true
            && oos.is_some_and(|value| value <= 0.0)
        {
            accepted = false;
            reasons.push("OOS metric <= 0".into());
        }
        let ratio = is
            .zip(oos)
            .filter(|(is, oos)| *is > 0.0 && *oos > 0.0)
            .map(|(is, oos)| oos / is);
        let minimum = self.acceptance["min_oos_is_ratio"].as_f64().unwrap();
        match ratio {
            Some(ratio) if ratio < minimum => {
                accepted = false;
                reasons.push(format!("OOS/IS ratio < {minimum}"));
            }
            None => reasons.push("OOS/IS ratio diagnostic only".into()),
            _ => {}
        }
        if reasons.is_empty() {
            reasons.push("accepted".into());
        }
        json!({"accepted":accepted,"review_status":if accepted {"Pass"} else {"Review"},
            "acceptance_reasons":reasons.join("; "),"oos_is_ratio":ratio})
    }
}

struct Sessions {
    labels: Vec<String>,
    counts: Vec<usize>,
    unit: String,
    step: usize,
}

impl Sessions {
    fn read(
        root: &Path,
        manifest: &Value,
        strategy: &Value,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Self, String> {
        let path = manifest["tables"]["execution_rows"]["path"]
            .as_str()
            .ok_or("Missing sealed execution table")?;
        let builder = ParquetRecordBatchReaderBuilder::try_new(
            File::open(root.join(path)).map_err(|error| error.to_string())?,
        )
        .map_err(|error| error.to_string())?;
        let label = builder
            .schema()
            .index_of("session_label")
            .map_err(|error| error.to_string())?;
        let decision_id = &strategy["data"]["stream_binding"]["decision_stream_id"];
        let decision = strategy["data"]["bar_time"]["streams"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|stream| &stream["stream_id"] == decision_id)
            .ok_or("Missing decision bar stream")?;
        let spec = &decision["bar_spec"];
        let unit = mode(&spec["unit"]);
        let step = spec["step"].as_u64().unwrap_or(1) as usize;
        let mut by_session = BTreeMap::new();
        for batch in builder.build().map_err(|error| error.to_string())? {
            checkpoint(canceled)?;
            let batch = batch.map_err(|error| error.to_string())?;
            let labels = batch
                .column(label)
                .as_any()
                .downcast_ref::<StringArray>()
                .ok_or("Invalid execution session label column")?;
            for label in labels.iter() {
                *by_session
                    .entry(label.ok_or("Null execution session label")?.to_owned())
                    .or_insert(0usize) += 1;
            }
        }
        let (labels, mut counts): (Vec<_>, Vec<_>) = by_session.into_iter().unzip();
        let minutes = |unit: &str| match unit {
            "minute" => 1,
            "hour" => 60,
            _ => 0,
        };
        let decision_minutes = minutes(&unit) * step;
        if decision_minutes > 0 {
            let execution = &manifest["execution_stream"]["bar_spec"];
            let execution_minutes = minutes(&mode(&execution["unit"]))
                * execution["step"].as_u64().unwrap_or(1) as usize;
            if execution_minutes == 0 {
                return Err("Intraday WFA requires typed intraday execution bars".into());
            }
            // The sealed table contains one row per symbol per execution bar.
            let symbols = manifest["execution_stream"]["symbols"]
                .as_array()
                .map_or(1, Vec::len)
                .max(1);
            let emit = decision["source"]["partial_final_bar_policy"] == "emit";
            for count in &mut counts {
                if *count % symbols != 0 {
                    return Err("WFA execution session has unaligned symbols".into());
                }
                let minutes = *count / symbols * execution_minutes;
                *count = minutes / decision_minutes
                    + usize::from(emit && minutes % decision_minutes != 0);
            }
        } else {
            counts.fill(1);
        }
        Ok(Self {
            labels,
            counts,
            unit,
            step,
        })
    }

    fn history_start(
        &self,
        start: &str,
        lookback: usize,
        calendar_points: usize,
    ) -> Result<&str, String> {
        let index = self
            .labels
            .binary_search_by(|label| label.as_str().cmp(start))
            .map_err(|_| "WFA session missing")?;
        let mut history = index;
        if lookback > 0 {
            if matches!(self.unit.as_str(), "week" | "month") {
                let date =
                    NaiveDate::parse_from_str(start, "%Y-%m-%d").map_err(|e| e.to_string())?;
                let span = self
                    .step
                    .checked_mul(lookback)
                    .ok_or("WFA lookback overflow")?;
                let threshold = if self.unit == "week" {
                    TimeDelta::try_weeks(i64::try_from(span).map_err(|e| e.to_string())?)
                        .and_then(|delta| date.checked_sub_signed(delta))
                } else {
                    date.checked_sub_months(Months::new(
                        u32::try_from(span).map_err(|e| e.to_string())?,
                    ))
                }
                .ok_or("WFA calendar lookback overflow")?
                .to_string();
                history = self.labels[..index].partition_point(|label| label < &threshold);
            } else {
                let mut available = 0;
                while history > 0 && available < lookback {
                    history -= 1;
                    available += self.counts[history];
                }
            }
        }
        if calendar_points > 0 {
            let month_start = &start[..7];
            let calendar_start = (0..index)
                .rev()
                .filter(|&i| {
                    &self.labels[i][..7] < month_start
                        && self.labels[i][..7] != self.labels[i + 1][..7]
                })
                .nth(calendar_points - 1)
                .unwrap_or(0);
            history = history.min(calendar_start);
        }
        Ok(&self.labels[history])
    }
}

pub(super) struct Results {
    pub rows: Vec<Value>,
    pub diagnostics: Vec<Value>,
    pub metadata: Value,
    pub stitched: Value,
    pub annualization: Value,
}

struct WindowRunner<'a> {
    options: &'a Options,
    bundle: MarketDataBundleV3,
    bundle_root: &'a Path,
    sessions: Sessions,
    lookback: usize,
    calendar_points: usize,
    canceled: &'a dyn Fn() -> bool,
    progress: &'a dyn Fn(Value),
}

struct Scored {
    metrics: Value,
    equity: Vec<Value>,
    portfolio: Value,
    annualization: Value,
}

impl WindowRunner<'_> {
    fn score(
        &self,
        candidate: &Value,
        start: &str,
        end: &str,
        scope: &str,
    ) -> Result<Scored, String> {
        checkpoint(self.canceled)?;
        let id = candidate["strategy"]["strategy_id"]
            .as_str()
            .ok_or("Missing candidate ID")?;
        let mut request = candidate.clone();
        request["request_id"] = json!(format!("{id}:{scope}:{start}:{end}"));
        request["workflow"]["run_scope"] = json!(scope);
        request["workflow"]["window"] = json!({
            "history_start":self.sessions.history_start(start, self.lookback, self.calendar_points)?,
            "start":start,"end":end,
        });
        request.as_object_mut().unwrap().remove("request_hash");
        request["request_hash"] = json!(crate::strategy_compiler::hash(&request, false));
        let request: EngineRequestV2 =
            serde_json::from_value(request).map_err(|error| error.to_string())?;
        crate::preflight::execution_guard(&request, &self.bundle, None)
            .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;

        let result = execute_engine_request_v3_with_callbacks(
            EngineRequestExecutionV3Input {
                engine_request: request,
                market_data_bundle: self.bundle.clone(),
                market_data_bundle_root: self.bundle_root.to_string_lossy().into_owned(),
                artifact_output_dir: None,
                artifact_run_id: None,
            },
            self.canceled,
            self.progress,
        )
        .map_err(|error| error.to_string())?;
        checkpoint(self.canceled)?;
        let actual = result["results"]
            .as_array()
            .and_then(|rows| rows.first())
            .unwrap_or(&result);
        let timeline = actual
            .get("timeline")
            .filter(|value| value.is_object())
            .unwrap_or(actual);
        if timeline["result_validation"]["status"] != "valid" {
            return Err("WFA candidate lacks valid canonical result evidence".into());
        }
        let tables = &timeline["result_tables"];
        let equity: Vec<_> = tables["equity_curve"]
            .as_array()
            .ok_or("WFA candidate has no equity curve")?
            .iter()
            .filter(|row| {
                row["Session_label"]
                    .as_str()
                    .is_some_and(|label| (start..=end).contains(&label))
            })
            .cloned()
            .collect();
        let (metrics, annualization) = self.options.metrics(id, &equity)?;
        let portfolio = portfolio_snapshot(&equity, tables);
        Ok(Scored {
            metrics,
            equity,
            portfolio,
            annualization,
        })
    }
}

fn portfolio_snapshot(equity: &[Value], tables: &Value) -> Value {
    fn column<'a>(equity: &'a [Value], key: &'a str) -> impl Iterator<Item = f64> + 'a {
        equity.iter().filter_map(move |row| number(&row[key]))
    }
    let mean = |key: &str| column(equity, key).sum::<f64>() / equity.len() as f64;
    let active_turnover: Vec<_> = column(equity, "Turnover")
        .filter(|value| value.abs() > 1e-12)
        .collect();
    let total_trade_cost = column(equity, "Trade_cost").sum::<f64>();
    let risk_count = tables["risk_gate_events"].as_array().map_or(0, Vec::len);
    let mut allocation = Vec::new();
    let mut contribution = Vec::new();
    let mut asset_count = 0;
    if let Some(columns) = equity.first().and_then(Value::as_object) {
        for weight in columns.keys().filter(|name| name.starts_with("Weight_")) {
            asset_count += 1;
            let asset = &weight["Weight_".len()..];
            let avg_weight = mean(weight);
            let last_weight = column(equity, weight).last().unwrap_or_default();
            let active_days = column(equity, weight)
                .filter(|value| value.abs() > 1e-12)
                .count();
            if active_days > 0 || avg_weight.abs() > 1e-12 || last_weight.abs() > 1e-12 {
                allocation.push(json!({"asset":asset,"avg_weight":avg_weight,"last_weight":last_weight,"active_days":active_days}));
            }
            let total = column(equity, &format!("Contribution_{asset}")).sum::<f64>();
            if total.abs() > 1e-12 || avg_weight.abs() > 1e-12 {
                contribution.push(
                    json!({"asset":asset,"return_contribution":total,"avg_weight":avg_weight}),
                );
            }
        }
    }
    let by_abs = |key: &'static str| {
        move |a: &Value, b: &Value| {
            number(&b[key])
                .unwrap()
                .abs()
                .total_cmp(&number(&a[key]).unwrap().abs())
        }
    };
    allocation.sort_by(by_abs("avg_weight"));
    contribution.sort_by(by_abs("return_contribution"));
    json!({"asset_count":asset_count,"allocation":allocation,"contribution":contribution,
        "active_rebalance_count":active_turnover.len(), "checkpoint_count":tables["rebalance_audit"].as_array().map_or(0, Vec::len),
        "avg_exposure":mean("Gross_exposure"),"avg_holdings":mean("Selected_count"),
        "avg_turnover":if active_turnover.is_empty(){0.0}else{active_turnover.iter().sum::<f64>() / active_turnover.len() as f64},
        "total_turnover":column(equity, "Turnover").map(f64::abs).sum::<f64>(), "total_trade_cost":total_trade_cost,
        "cost_drag":total_trade_cost / number(&equity[0]["Equity_value"]).unwrap(),
        "risk_gate_event_count":risk_count,"risk_gate_summary":{"event_count":risk_count}})
}

fn viability(
    options: &Options,
    strategy: &Value,
    scored: &Scored,
    params: &Value,
    size: usize,
) -> Value {
    let mut config = strategy.clone();
    for (name, value) in params.as_object().into_iter().flatten() {
        config["parameter_domains"][name] = json!([value]);
    }
    config["features"] = json!([config["features"], params]);
    let lookback = wfa_planner::strategy_lookback(&config);
    let active = scored.portfolio["active_rebalance_count"]
        .as_u64()
        .unwrap_or_default();
    let exposure = scored
        .equity
        .iter()
        .filter(|row| number(&row["Gross_exposure"]).is_some_and(|value| value.abs() > 1e-12))
        .count() as f64
        / scored.equity.len() as f64;
    let nonzero = scored
        .equity
        .iter()
        .skip(1)
        .filter(|row| number(&row["Portfolio_return"]).is_some_and(|value| value.abs() > 1e-12))
        .count();
    let enabled = options.constraints["enabled"] == true;
    let mut reasons = Vec::new();
    if enabled {
        for (value, key, reason) in [
            (
                active as f64,
                "min_is_active_rebalances",
                "is_active_rebalances_below",
            ),
            (exposure, "min_is_exposure_ratio", "is_exposure_ratio_below"),
            (
                nonzero as f64,
                "min_is_nonzero_return_days",
                "is_nonzero_return_days_below",
            ),
        ] {
            let minimum = options.constraints[key].as_f64().unwrap();
            if value < minimum {
                reasons.push(format!("{reason}_{minimum}"));
            }
        }
        let max = options.constraints["max_lookback_fraction_of_train"]
            .as_f64()
            .unwrap();
        if max > 0.0 && size > 0 && lookback as f64 / size as f64 > max {
            reasons.push(format!("lookback_fraction_above_{max}"));
        }
    }
    let passed = reasons.is_empty();
    if passed {
        reasons.push(
            if enabled {
                "meets_selection_constraints"
            } else {
                "selection_constraints_disabled"
            }
            .into(),
        );
    }
    json!({"candidate_viability_pass":passed,"candidate_viability_reasons":reasons.join("; "),
        "is_active_rebalance_count":active,"is_exposure_ratio":exposure,"is_nonzero_return_days":nonzero,"candidate_max_lookback":lookback})
}

pub(super) struct Workload<'a> {
    pub config: &'a Value,
    pub strategy: &'a Value,
    pub options: &'a Options,
    pub candidates: &'a [Value],
    pub bundle_root: &'a Path,
    pub manifest: Value,
}

pub(super) fn execute(
    workload: Workload<'_>,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Results, String> {
    let Workload {
        config,
        strategy,
        options,
        candidates,
        bundle_root,
        manifest,
    } = workload;
    let sessions = Sessions::read(bundle_root, &manifest, strategy, canceled)?;
    let plan = wfa_planner::plan_sessions(
        config,
        strategy,
        Timeline {
            session_labels: sessions.labels.clone(),
            decision_bar_counts: Some(sessions.counts.clone()),
        },
    )?;
    let windows = plan["windows"]
        .as_array()
        .filter(|rows| !rows.is_empty())
        .ok_or("No WFA windows")?;
    let runner = WindowRunner {
        options,
        bundle: serde_json::from_value(manifest).map_err(|e| e.to_string())?,
        bundle_root,
        sessions,
        lookback: wfa_planner::strategy_lookback(strategy),
        calendar_points: calendar_points(strategy),
        canceled,
        progress,
    };
    let count = candidates.len();
    let mut rows = Vec::new();
    let mut diagnostics = Vec::new();
    let mut outcomes = Vec::new();
    let mut annualization = Value::Null;
    for (index, window) in windows.iter().enumerate() {
        checkpoint(canceled)?;
        let window_id = index + 1;
        let start = window["train_start"].as_str().unwrap();
        let end = window["train_end"].as_str().unwrap();
        let test_start = window["test_start"].as_str().unwrap();
        let test_end = window["test_end"].as_str().unwrap();
        let labels = &runner.sessions.labels;
        let train_size = runner.sessions.counts[labels
            .partition_point(|label| label.as_str() < start)
            ..labels.partition_point(|label| label.as_str() <= end)]
            .iter()
            .sum();
        let mut scores = Vec::with_capacity(count);
        for (index, candidate) in candidates.iter().enumerate() {
            progress(
                json!({"step":"validation_workflow","phase":"train","message":"Evaluating IS candidate",
                "window_id":window_id,"window_count":windows.len(),"candidate_completed":index,"candidate_total":count}),
            );
            let scored = runner.score(candidate, start, end, "validation_train_window")?;
            let parameters = &candidate["workflow"]["resolved_parameters"];
            let evidence = viability(options, strategy, &scored, parameters, train_size);
            diagnostics.push(merge(window, json!({
                "window_id":window_id,"workflow":strategy["platform"]["workflow_id"],
                "wfa_row_type":"candidate_diagnostic","candidate_id":candidate["strategy"]["strategy_id"],
                "semantic_combo":semantic_combo(parameters),"params_json":parameters.to_string(),
                "train_backend":"rust_native","is_sharpe":scored.metrics["sharpe"],"is_calmar":scored.metrics["calmar"],
                "is_total_return":scored.metrics["total_return"],"is_metrics":scored.metrics,
            }), &evidence));
            annualization = scored.annualization;
            scores.push((scored.metrics, evidence));
        }
        let pool: Vec<_> = scores
            .iter()
            .enumerate()
            .filter(|(_, (_, viability))| viability["candidate_viability_pass"] == true)
            .collect();
        let mut tests = BTreeMap::new();
        for objective in &options.objectives {
            checkpoint(canceled)?;
            let mut outcome = merge(
                window,
                json!({"window_id":window_id,"objective":objective,"candidate_count":count}),
                &Value::Null,
            );
            let rankable = pool
                .iter()
                .filter(|(_, (train, _))| number(&train[objective]).is_some())
                .count();
            let mut selected = None;
            for (index, (train, _)) in &pool {
                if let Some(metric) = number(&train[objective]) {
                    if selected.is_none_or(|(_, best)| metric > best) {
                        selected = Some((*index, metric));
                    }
                }
            }
            let winner = if options.fixed {
                Some(0)
            } else {
                selected.map(|(index, _)| index)
            };
            let Some(winner) = winner else {
                outcome["status"] = json!("not_selected");
                outcome["reason"] = json!(if pool.is_empty() {
                    "no_eligible_candidates"
                } else {
                    "no_rankable_candidates"
                });
                outcome["rankable_count"] = json!(rankable);
                outcomes.push(outcome);
                continue;
            };
            outcome["status"] = json!(if options.fixed {
                "fixed_policy"
            } else {
                "selected"
            });
            outcome["reason"] = Value::Null;
            outcome["rankable_count"] = if options.fixed {
                Value::Null
            } else {
                json!(rankable)
            };
            outcomes.push(outcome);
            let candidate = &candidates[winner];
            let test = match tests.entry(winner) {
                std::collections::btree_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::btree_map::Entry::Vacant(entry) => {
                    progress(
                        json!({"step":"validation_workflow","phase":"test","message":"Evaluating selected OOS candidate",
                        "window_id":window_id,"window_count":windows.len(),"candidate_completed":count,"candidate_total":count}),
                    );
                    entry.insert(runner.score(
                        candidate,
                        test_start,
                        test_end,
                        "validation_test_window",
                    )?)
                }
            };
            let (train, evidence) = &scores[winner];
            let mut verdict = options.verdict(objective, train, &test.metrics);
            if options.fixed && evidence["candidate_viability_pass"] != true {
                verdict["accepted"] = json!(false);
                verdict["review_status"] = json!("Review");
                verdict["acceptance_reasons"] = json!(format!(
                    "{}; fixed policy did not meet selection constraints",
                    verdict["acceptance_reasons"].as_str().unwrap_or_default()
                ));
            }
            let parameters = &candidate["workflow"]["resolved_parameters"];
            let mut row = merge(
                window,
                json!({
                    "window_id":window_id,"objective":objective,"workflow":strategy["platform"]["workflow_id"],
                "wfa_row_type":"selected_optimum","semantic_combo":semantic_combo(parameters),"params_json":parameters.to_string(),
                    "candidate_id":candidate["strategy"]["strategy_id"],"candidate_count":count,"total_candidate_count":count,
                    "candidate_budget_applied":false,"candidate_budget_policy":"full_grid","candidate_budget_method":"full_grid",
                    "selection_pool_count":pool.len(),"rankable_count":rankable,"selection_pool_total_count":count,
                    "selection_constraints_applied":options.constraints["enabled"],
                    "selection_source":if options.fixed {"fixed_policy"} else {"unified_portfolio_wfa"},
                    "selection_rank":(!options.fixed).then_some(1),"selection_metric":(!options.fixed).then_some(objective),
                "selection_evidence":selection_evidence(options.fixed, objective, pool.len(), count),
                "train_start_date":format!("{start}T00:00:00"),"train_end_date":format!("{end}T00:00:00"),
                "test_start_date":format!("{test_start}T00:00:00"),"test_end_date":format!("{test_end}T00:00:00"),
                    "is_sharpe":train["sharpe"],"is_calmar":train["calmar"],"is_total_return":train["total_return"],
                    "is_cagr":train["cagr"],"is_max_drawdown":train["max_drawdown"],"is_trade_count":train["trade_count"],
                    "oos_sharpe":test.metrics["sharpe"],"oos_calmar":test.metrics["calmar"],"oos_total_return":test.metrics["total_return"],
                    "oos_cagr":test.metrics["cagr"],"oos_max_drawdown":test.metrics["max_drawdown"],"oos_trade_count":test.metrics["trade_count"],
                    "is_metrics":train,"oos_metrics":test.metrics,"oos_equity_curve":test.equity,"oos_portfolio":test.portfolio,
                    "oos_rebalance_count":test.portfolio["active_rebalance_count"],"oos_avg_exposure":test.portfolio["avg_exposure"],
                    "oos_avg_holdings":test.portfolio["avg_holdings"],"oos_total_turnover":test.portfolio["total_turnover"],
                    "oos_cost_drag":test.portfolio["cost_drag"],"oos_risk_gate_summary":test.portfolio["risk_gate_summary"],
                    "oos_risk_gate_event_count":test.portfolio["risk_gate_event_count"],
                }),
                evidence,
            );
            row.as_object_mut()
                .unwrap()
                .extend(verdict.as_object().unwrap().clone());
            rows.push(row);
        }
    }
    let mut stitched = serde_json::Map::new();
    for objective in &options.objectives {
        let selected: Vec<_> = rows
            .iter()
            .filter(|row| row["objective"] == *objective)
            .collect();
        if let Some(first) = selected.first() {
            stitched.insert(
                objective.clone(),
                stitch(options, &selected, first["candidate_id"].as_str().unwrap())?,
            );
        }
    }
    let metadata = json!({"schema_version":"unified_portfolio_wfa_result.v1","row_contract":"selected_optimum_per_window",
        "workflow":strategy["platform"]["workflow_id"],"window_count":windows.len(),
        "windowing":{"effective_train_size":plan["train_size"],"effective_test_size":plan["test_size"],"effective_step_size":plan["step_size"],
            "requested_size_mode":config["windowing"]["size_mode"],"actual_window_count":windows.len(),
            "total_observations":runner.sessions.labels.len(),"strategy_max_lookback":runner.lookback,
            "train_warmup_policy":"use_available_pre_window_history_and_report_completeness"},
        "objectives":options.objectives,"primary_objective":config["optimizer"]["primary_objective"].as_str().unwrap_or(&options.objectives[0]),
        "candidate_count":count,"total_candidate_count":count,"candidate_budget":null,"candidate_budget_seed":null,
        "candidate_budget_policy":"full_grid","candidate_budget_method":"full_grid",
        "candidate_budget_applied":false,"selection_constraints":options.constraints,"acceptance_config":options.acceptance,
        "selection_outcomes":outcomes,"annualization":annualization});
    Ok(Results {
        rows,
        diagnostics,
        metadata,
        stitched: Value::Object(stitched),
        annualization,
    })
}

fn semantic_combo(parameters: &Value) -> Value {
    if parameters
        .as_object()
        .is_some_and(serde_json::Map::is_empty)
    {
        json!({"policy":"fixed"})
    } else {
        parameters.clone()
    }
}

fn selection_evidence(fixed: bool, objective: &str, pool: usize, count: usize) -> String {
    if fixed {
        return "configured fixed policy; no ranking".into();
    }
    let label = match objective {
        "sharpe" => "Sharpe",
        "calmar" => "Calmar",
        _ => "Total Return",
    };
    if pool < count {
        format!("rank=1 by IS {label} among {pool}/{count} viable candidates")
    } else {
        format!("rank=1 by IS {label}")
    }
}

fn merge(window: &Value, mut row: Value, fields: &Value) -> Value {
    let output = row.as_object_mut().unwrap();
    output.extend(window.as_object().unwrap().clone());
    if let Some(fields) = fields.as_object() {
        output.extend(fields.clone());
    }
    row
}

fn calendar_points(strategy: &Value) -> usize {
    strategy["computed_fields"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|field| {
            field["op"] == "indicator.calendar_return" && field["sampling"] == "month_end"
        })
        .filter_map(|field| {
            let lag = &field["start_lag"];
            lag.as_u64().or_else(|| {
                let axis = &strategy["parameter_domains"][lag["param_ref"].as_str()?];
                crate::strategy_compiler::axis(axis)
                    .ok()?
                    .1
                    .iter()
                    .filter_map(Value::as_u64)
                    .max()
            })
        })
        .max()
        .map_or(0, |lag| lag as usize + 1)
}

fn stitch(options: &Options, selected: &[&Value], candidate: &str) -> Result<Value, String> {
    let mut stitched: Vec<Value> = Vec::new();
    let mut nav = 1.0;
    let mut previous_date = String::new();
    let mut trades = 0.0;
    for window in selected {
        let curve = window["oos_equity_curve"]
            .as_array()
            .ok_or("Missing selected OOS curve")?;
        let mut prior = number(&curve[0]["Equity_value"]).ok_or("Missing first OOS equity")?;
        trades += number(&window["oos_trade_count"]).unwrap_or_default();
        // Earlier windows own overlapping sessions. A fresh account contributes
        // its first observable return only when both observations are in that account.
        for row in curve {
            let date = row["Session_label"]
                .as_str()
                .ok_or("Missing OOS session label")?;
            let equity = number(&row["Equity_value"]).ok_or("Missing OOS equity")?;
            if date > previous_date.as_str() {
                nav *= equity / prior;
                stitched.push(json!({"Session_label":date,"Equity_value":nav}));
                previous_date = date.to_owned();
            }
            prior = equity;
        }
    }
    let (mut metrics, _) = options.metrics(candidate, &stitched)?;
    metrics["trade_count"] = json!(trades);
    Ok(
        json!({"schema_version":"wfa_stitched_oos.v1","overlap_policy":"earliest_window",
        "trade_count_scope":"sum_selected_window_accounts",
        "window_count":selected.len(),"metrics":metrics,"equity_curve":stitched}),
    )
}
