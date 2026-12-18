use std::collections::{BTreeMap, HashSet};
use std::fs::File;
use std::path::Path;

use arrow_array::StringArray;
use chrono::{Months, NaiveDate, TimeDelta};
use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ProjectionMask};
use serde_json::{json, Value};

use super::{checkpoint, mode};
use crate::desktop_runner::backtest;
use crate::desktop_runner::backtest::publication::{storage_id, WfaWindow};
use sha2::{Digest, Sha256};
use crate::engine_request::EngineRequestV2;
use crate::engine_runtime::{
    execute_planned, EngineRequestExecutionV3Input, ResultMaterializationV1,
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
    pub retain_windows: bool,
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
        let policy = &strategy["data"]["evaluation_policy"];
        if !policy.is_null() && policy["start_mode"] != "cold_start" {
            return Err("Desktop WFA requires cold_start scoring.".into());
        }
        let domains = strategy["parameter_domains"]
            .as_object()
            .ok_or("Missing parameter domains")?;
        let parameters = crate::desktop_runner::backtest::parameter_grid(domains, bytes, 100_000)?;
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
            retain_windows: flag(&config["outputs"]["window_backtests"], false),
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
        let projection = ProjectionMask::roots(builder.parquet_schema(), [label]);
        for batch in builder.with_projection(projection).build().map_err(|error| error.to_string())? {
            checkpoint(canceled)?;
            let batch = batch.map_err(|error| error.to_string())?;
            let labels = batch
                .column(0)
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
        if let Some(decision_minutes) = std::num::NonZeroUsize::new(decision_minutes) {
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
                *count = if emit {
                    minutes.div_ceil(decision_minutes.get())
                } else {
                    minutes / decision_minutes
                };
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

    fn evaluation_range(&self, request: &Value) -> std::ops::Range<usize> {
        let data = &request["data_requirements"];
        let window = &request["workflow"]["window"];
        let bound = |key: &str, data_key: &str| {
            window[key].as_str().or_else(|| data[data_key].as_str())
                .map(|value| value.split('T').next().unwrap_or(value).to_owned())
        };
        // The Python runner uses the entire execution grid for an unbounded
        // normalized-equity request. Bound stock and perpetual sources keep
        // their declared score interval while permitting earlier seed data.
        if !backtest::binance_perpetual(request)
            && request["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"].is_null()
            && window["start"].is_null() && window["end"].is_null()
        {
            return 0..self.labels.len();
        }
        let start = bound("start", "start_date")
            .map_or(0, |start| self.labels.partition_point(|label| label < &start));
        let end = bound("end", "end_date")
            .map_or(self.labels.len(), |end| self.labels.partition_point(|label| label <= &end));
        start..end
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
    scratch: &'a Path,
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
    native_viability: Value,
    link: Value,
}

impl WindowRunner<'_> {
    fn score(
        &self,
        candidate: &Value,
        start: &str,
        end: &str,
        scope: &str,
        publisher: &mut Option<WfaWindow<'_>>,
    ) -> Result<Scored, String> {
        checkpoint(self.canceled)?;
        let id = candidate["strategy"]["strategy_id"]
            .as_str()
            .ok_or("Missing candidate ID")?;
        let mut request = candidate.clone();
        let request_id = format!("{id}:{scope}:{start}:{end}");
        request["request_id"] = json!(request_id);
        let perpetual = backtest::binance_perpetual(candidate);
        let cash = candidate["simulation"]["cash_quantity_capability"].is_object();
        if perpetual {
            request["simulation"]["perpetual_execution_spec"]["account"]["identity"]["execution_id"] =
                json!(request_id);
        }
        request["workflow"]["run_scope"] = json!(scope);
        let prior_bar = candidate["simulation"]["cash_quantity_capability"]["capacity_policy"]["kind"]
            == "prior_completed_bar";
        let mut history = self.sessions.history_start(
            start, self.lookback.max(usize::from(prior_bar)), self.calendar_points,
        )?;
        // A reused bundle can contain sessions earlier than the requested
        // history. Those sessions must not seed a narrower WFA run.
        if candidate["data_requirements"]["provider_config"].get("sealed_bundle_reuse").is_some() {
            if let Some(lower) = candidate["workflow"]["window"]["history_start"].as_str() {
                history = history.max(lower);
            }
        }
        request["workflow"]["window"] = json!({
            "history_start":history,
            "start":start,"end":end,
        });
        request.as_object_mut().unwrap().remove("request_hash");
        request["request_hash"] = json!(crate::strategy_compiler::hash(&request, false));
        let train = scope == "validation_train_window";
        let account = cash || perpetual;
        let run = publisher.as_ref().filter(|_| account).map(|publisher| {
            let parent = &publisher.submission.run_id;
            let identity = format!("{parent}:{}", request["request_hash"]);
            let hash = format!("{:x}", Sha256::digest(identity.as_bytes()));
            format!("wfa_{}_{}", &parent[..parent.len().min(20)], &hash[..24])
        });
        let snapshot = run.as_ref().map(|run| publisher.as_mut().unwrap().stage(run)).transpose()?;
        let scratch = (account && snapshot.is_none())
            .then(|| tempfile::tempdir_in(self.scratch))
            .transpose()
            .map_err(|error| error.to_string())?;
        let target = snapshot.as_ref().map(|path| path.join("managed_artifacts"))
            .or_else(|| scratch.as_ref().map(|dir| dir.path().to_owned()))
            .map(|dir| dir.to_string_lossy().into_owned());
        let typed: EngineRequestV2 =
            serde_json::from_value(request.clone()).map_err(|error| error.to_string())?;
        let plan = crate::preflight::execution_guard(&typed, &self.bundle, None)
            .map_err(|diagnostic| format!("{}: {}", diagnostic.code, diagnostic.message))?;

        let storage = account.then(|| storage_id(&request_id));
        let bundle_root = self.bundle_root.to_string_lossy().into_owned();
        let result = if perpetual && train {
            crate::perpetual_result_artifacts::execute_summary_with_observer(
                &typed, &self.bundle, &bundle_root, target.as_deref().unwrap(),
                storage.as_deref().unwrap(), self.canceled, &|_| {}, Some(self.progress),
            )
        } else {
            execute_planned(
                EngineRequestExecutionV3Input {
                    engine_request: typed,
                    market_data_bundle: self.bundle.clone(),
                    market_data_bundle_root: bundle_root,
                    artifact_output_dir: target.clone(),
                    artifact_run_id: storage,
                },
                plan,
                ResultMaterializationV1::Full,
                self.canceled,
                self.progress,
            )
        }.map_err(|error| error.to_string())?;
        checkpoint(self.canceled)?;
        if account {
            let mut scored = score_account(&result, std::path::Path::new(target.as_deref().unwrap()), cash, id, (!train).then_some((start, end)), self.canceled)?;
            if let (Some(run), Some(snapshot), Some(publisher)) = (run, snapshot, publisher) {
                publisher.publish(run.clone(), &snapshot, &request, &result, !train, self.canceled, self.progress)?;
                scored.link = json!({"run_id":run,"backtest_id":id,"detail_available":!perpetual || !train});
            }
            return Ok(scored);
        }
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
        if equity.is_empty() {
            return Err("WFA candidate has no scored equity rows".into());
        }
        let (metrics, annualization) = self.options.metrics(id, &equity)?;
        let portfolio = portfolio_snapshot(&equity, tables);
        Ok(Scored {
            metrics,
            equity,
            portfolio,
            annualization,
            native_viability: Value::Null,
            link: Value::Null,
        })
    }
}

fn score_account(
    result: &Value,
    target: &std::path::Path,
    cash: bool,
    candidate: &str,
    range: Option<(&str, &str)>,
    canceled: &dyn Fn() -> bool,
) -> Result<Scored, String> {
    let (performance, validation, owner, path, annualization, portfolio, native_viability, contract) =
        if cash {
            let native = &result["cash_performance"];
            let performance = &native["metrics"];
            let ledger = &result["cash_ledger_result"];
            (
                performance, &result["cash_native_validation"], &native["candidate_id"],
                &native["equity_curve"]["path"], performance["Annualization"].clone(),
                json!({"account_model":"cash_spot","accounting_backend":"rust_cash_ledger_v230",
                    "native_performance":crate::native_paths::cash_performance(native),"native_trade_summary":ledger["trade_summary"],
                    "allocation":[],"contribution":[]}),
                &native["wfa_viability"], "cash_wfa_viability.v1",
            )
        } else {
            let native = &result["perpetual_backtest_result"];
            let summary = &native["summary"];
            let performance = &summary["performance"];
            (
                performance, &result["result_validation"], &native["candidate_id"],
                &native["artifacts"]["execution_equity_curve"]["path"],
                json!({"account_model":"usdt_perpetual","periods_per_year":performance["periods_per_year"],
                    "risk_free_rate_annual":performance["risk_free_rate_annual"],
                    "valuation_projection":performance["valuation_projection"]}),
                json!({"account_model":"usdt_perpetual","accounting_backend":"rust_perpetual_account",
                    "native_summary":summary,"fill_count":summary["actual_fills"],
                    "allocation":[],"contribution":[]}),
                &summary["wfa_viability"], "perpetual_wfa_viability.v1",
            )
        };
    if validation["status"] != "valid" || owner != candidate {
        return Err("WFA account result lacks canonical validation or candidate identity".into());
    }
    if native_viability["schema_version"] != contract {
        return Err("WFA account result lacks native viability evidence".into());
    }
    let metrics = json!({"sharpe":performance["Sharpe"],"calmar":performance["Calmar"],
        "total_return":performance["Total_return"],"max_drawdown":performance["Max_drawdown"],
        "cagr":performance["Annualized_return (CAGR)"],"trade_count":performance["Trade_count"]});
    if ["total_return", "max_drawdown"].iter().any(|key| number(&metrics[key]).is_none()) {
        return Err("WFA account result lacks finite performance metrics".into());
    }
    let equity = range.map(|range| {
        let raw=path.as_str().ok_or("Missing WFA account equity artifact")?;
        let file = if cash {
            std::path::PathBuf::from(raw)
        } else {
            let owner=target.join(format!("perpetual_{}",result["perpetual_backtest_result"]["run_id"].as_str().ok_or("Missing WFA artifact owner")?));
            let file=owner.join("execution_equity_curve.parquet");
            if !crate::native_paths::matches(path,&file) {return Err("Invalid WFA equity path".into());}
            file
        };
        account_equity(&file.to_string_lossy(), range, canceled)
    }).transpose()?.unwrap_or_default();
    Ok(Scored {
        metrics, equity, portfolio, annualization,
        native_viability: native_viability.clone(),
        link: Value::Null,
    })
}

fn account_equity(
    path: &str,
    (start, end): (&str, &str),
    canceled: &dyn Fn() -> bool,
) -> Result<Vec<Value>, String> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|error| error.to_string())?)
        .map_err(|error| error.to_string())?;
    let indices = ["Equity_value", "Session_label", "Time"]
        .map(|name| builder.schema().index_of(name))
        .into_iter()
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let projection = ProjectionMask::roots(builder.parquet_schema(), indices);
    let mut equity = Vec::new();
    for batch in builder.with_projection(projection).build().map_err(|error| error.to_string())? {
        checkpoint(canceled)?;
        let batch = batch.map_err(|error| error.to_string())?;
        let column = |name| batch.column_by_name(name).ok_or("Missing WFA equity column");
        let labels = column("Session_label")?.as_any().downcast_ref::<StringArray>()
            .ok_or("Invalid WFA account session labels")?;
        let nav = column("Equity_value")?;
        let time = column("Time")?;
        for (index, label) in labels.iter().enumerate() {
            if let Some(label) = label.filter(|label| (start..=end).contains(label)) {
                equity.push(json!({"Session_label":label,
                    "Equity_value":crate::detail::detail_arrow_value(nav.as_ref(), index)?,
                    "Time":crate::detail::detail_arrow_value(time.as_ref(), index)?}));
            }
        }
    }
    if equity.is_empty() {
        return Err("WFA account result has no scored equity rows".into());
    }
    Ok(equity)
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
    calendar_span: Option<Option<usize>>,
) -> Value {
    let mut config = strategy.clone();
    for (name, value) in params.as_object().into_iter().flatten() {
        config["parameter_domains"][name] = json!([value]);
    }
    config["features"] = json!([config["features"], params]);
    let lookback = wfa_planner::strategy_lookback(&config)
        .max(calendar_span.flatten().unwrap_or_default());
    let evidence = &scored.native_viability;
    let active = evidence["active_executed_session_count"].as_u64().unwrap_or_else(||
        scored.portfolio["active_rebalance_count"]
        .as_u64()
        .unwrap_or_default());
    let exposure = number(&evidence["exposure_ratio"]).unwrap_or_else(|| scored
        .equity
        .iter()
        .filter(|row| number(&row["Gross_exposure"]).is_some_and(|value| value.abs() > 1e-12))
        .count() as f64
        / scored.equity.len() as f64);
    let nonzero = evidence["nonzero_return_days"].as_u64().unwrap_or_else(|| scored
        .equity
        .iter()
        .skip(1)
        .filter(|row| number(&row["Portfolio_return"]).is_some_and(|value| value.abs() > 1e-12))
        .count() as u64);
    let enabled = options.constraints["enabled"] == true;
    let mut reasons = Vec::new();
    if enabled {
        if calendar_span == Some(None) {
            reasons.push("calendar_month_end_lookback_unavailable".to_owned());
        }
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
    pub scratch: &'a Path,
    pub manifest: Value,
}

pub(super) fn execute(
    workload: Workload<'_>,
    mut publisher: Option<WfaWindow<'_>>,
    canceled: &dyn Fn() -> bool,
    progress: &dyn Fn(Value),
) -> Result<Results, String> {
    let Workload {
        config,
        strategy,
        options,
        candidates,
        bundle_root,
        scratch,
        manifest,
    } = workload;
    let sessions = Sessions::read(bundle_root, &manifest, strategy, canceled)?;
    let range = sessions.evaluation_range(&candidates[0]);
    if range.is_empty() {
        return Err("WFA evaluation interval has no execution sessions".into());
    }
    let total_sessions = range.len();
    let plan = wfa_planner::plan_sessions(
        config,
        strategy,
        Timeline {
            session_labels: sessions.labels[range.clone()].to_vec(),
            decision_bar_counts: Some(sessions.counts[range].to_vec()),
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
        scratch,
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
            let scored = runner.score(candidate, start, end, "validation_train_window", &mut publisher)?;
            let parameters = &candidate["workflow"]["resolved_parameters"];
            let account = &scored.native_viability;
            let calendar = (account["schema_version"] == "cash_wfa_viability.v1")
                .then(|| calendar_points_for(strategy, parameters))
                .filter(|points| *points > 0);
            let calendar_span = calendar.map(|points| {
                let month_ends: Vec<_> = labels.windows(2).enumerate()
                    .filter(|(_, pair)| (start..=end).contains(&pair[0].as_str()) && pair[0][..7] != pair[1][..7])
                    .map(|(index, _)| index)
                    .collect();
                month_ends.windows(points).map(|ends| ends[points - 1] - ends[0]).max()
            });
            let size = if calendar.is_some() {
                account["scored_session_count"].as_u64().unwrap_or_default() as usize
            } else {
                train_size
            };
            let evidence = viability(options, strategy, &scored, parameters, size, calendar_span);
            let backend = match account["schema_version"].as_str() {
                Some("cash_wfa_viability.v1") => "rust_cash_account",
                Some("perpetual_wfa_viability.v1") => "rust_perpetual_account",
                _ => "rust_native",
            };
            let mut diagnostic = merge(window, json!({
                "window_id":window_id,"workflow":strategy["platform"]["workflow_id"],
                "wfa_row_type":"candidate_diagnostic","candidate_id":candidate["strategy"]["strategy_id"],
                "semantic_combo":semantic_combo(parameters),"params_json":parameters.to_string(),
                "train_backend":backend,"is_sharpe":scored.metrics["sharpe"],"is_calmar":scored.metrics["calmar"],
                "is_total_return":scored.metrics["total_return"],"is_metrics":scored.metrics,
            }), &evidence);
            attach_link(&mut diagnostic, &scored.link);
            diagnostics.push(diagnostic);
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
                        &mut publisher,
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
            attach_link(&mut row, &test.link);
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
            "total_observations":total_sessions,"strategy_max_lookback":runner.lookback,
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

fn attach_link(row: &mut Value, link: &Value) {
    if link.is_object() {
        row["linked_backtest_run_id"] = link["run_id"].clone();
        row["linked_backtest_id"] = link["backtest_id"].clone();
        row["linked_backtest"] = link.clone();
        row["result_materialization"] = json!(if link["detail_available"] == true { "full" } else { "summary_only" });
    }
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
    calendar_points_for(strategy, &Value::Null)
}

fn calendar_points_for(strategy: &Value, parameters: &Value) -> usize {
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
                let name = lag["param_ref"].as_str()?;
                if let Some(value) = parameters[name].as_u64() {
                    return Some(value);
                }
                let axis = &strategy["parameter_domains"][name];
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
        // The WFA grid uses market sessions. Stitch the close of each session
        // so intraday windows contribute their complete session return.
        let closes = curve.iter().enumerate().filter(|(index, row)|
            curve.get(index + 1).is_none_or(|next| row["Session_label"] != next["Session_label"]));
        for (_, row) in closes {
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
