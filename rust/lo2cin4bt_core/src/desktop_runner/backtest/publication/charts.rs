use std::fs::{self, File};
use std::path::Path;

use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::super::super::selected_replay::{artifact, display, read_json, write_json};
use super::{checkpoint, error};
use crate::metrics_parquet::{run_metrics_parquet_files, MetricsParquetFilesInput};

const CURVES: &[&str] = &[
    "ohlc",
    "equity_series",
    "drawdown_series",
    "benchmark_series",
];
const TABLES: &[&str] = &[
    "trade_rows",
    "closed_trade_rows",
    "holding_rows",
    "rebalance_rows",
    "allocation_change_rows",
    "risk_gate_rows",
    "yearly_return_rows",
    "monthly_return_rows",
    "asset_contribution_rows",
    "turnover_distribution",
];

pub(super) struct ChartArtifacts<'a> {
    pub tables: &'a Map<String, Value>,
    pub paths: &'a Value,
    pub hashes: &'a Value,
}

pub(super) struct Charts<'a> {
    pub app: &'a Path,
    pub chart: &'a Path,
    pub snapshot: &'a Path,
    pub run: &'a str,
    pub now: &'a str,
    pub canceled: &'a dyn Fn() -> bool,
    pub records: &'a mut Vec<Value>,
}

pub(super) fn string(value: &Value) -> Result<&str, String> {
    value.as_str().ok_or_else(|| "Missing result string".into())
}

impl Charts<'_> {
    pub(super) fn publish_cash(
        &mut self,
        requests: &[Value],
        envelope: &Value,
        matrix: &Value,
        summary: &Value,
        hashes: &Value,
    ) -> Result<(), String> {
        let request = &requests[0];
        let rows = matrix["rows"].as_array().ok_or("Missing cash rows")?;
        fs::create_dir(self.chart.join("shared_series")).map_err(error)?;
        let mut series = Vec::with_capacity(rows.len());
        let mut benchmark_series = Value::Null;
        let mut annualization = Value::Null;
        for (row, result) in rows.iter().zip(super::cash::children(envelope)) {
            checkpoint(self.canceled)?;
            let performance = &result["cash_performance"];
            annualization = performance["metrics"]["Annualization"].clone();
            let source = Path::new(string(&performance["equity_curve"]["path"])?);
            let (x, y, benchmark) = super::cash::nav(source, self.canceled)?;
            if benchmark_series.is_null() {
                if let Some(y) = benchmark {
                    let data_ref = self.put("chart_xy", json!({"x":x,"y":y}))?;
                    benchmark_series = json!({"backtest_id":"benchmark","label":request["data_requirements"]["benchmark"]["label"],
                        "data_ref":data_ref});
                }
            }
            let data_ref = self.put("chart_xy", json!({"x":x,"y":y}))?;
            series.push(json!({"backtest_id":row["backtest_id"],"label":row["label"],"data_ref":data_ref}));
        }
        let (available, categories) = categories(rows);
        let clock = &request["data_requirements"]["bar_time"];
        let binding = &request["strategy"]["stream_binding"];
        let streams = clock["streams"].as_array().ok_or("Missing cash bar clock")?;
        let stream = |id: &Value| streams.iter().find(|stream| &stream["stream_id"] == id).ok_or("Missing bound cash stream");
        let execution = stream(&binding["execution_stream_id"])?;
        let decision = stream(&binding["decision_stream_id"])?;
        let time_context = json!({"execution":execution,"decision":decision,"session":clock["session_model"],"timestamp":clock["timestamp_model"]});
        let mut strategy = summary.clone();
        strategy["time_context"] = time_context.clone();
        strategy["strategy_id"] = request["strategy"]["base_strategy_id"].clone();
        strategy["calendar_id"] = clock["session_model"]["calendar_id"].clone();
        strategy["timezone"] = clock["session_model"]["timezone"].clone();
        strategy["annualization"] = annualization.clone();
        let benchmark_status = if !benchmark_series.is_null() {
            json!({"status":"available"})
        } else if request["data_requirements"]["benchmark"].is_object() {
            json!({"status":"unavailable","reason_code":"benchmark_series_unavailable","message":"Benchmark series unavailable."})
        } else {
            json!({"status":"not_configured","reason_code":"benchmark_not_configured","message":"No benchmark is configured."})
        };
        let mut overview_rows: Vec<_> = rows.iter().collect();
        overview_rows.sort_by(|left, right| {
            left["backtest_id"].as_str().cmp(&right["backtest_id"].as_str())
        });
        let path = self.chart.join("metrics_overview_payload.json");
        write_json(&path, &json!({"schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1","run_id":self.run,
            "payload":{"schema_version":"1.32","contract_id":"lo2cin4bt-app-metrics-overview-payload-v1",
                "projection_source":"validated_json_contracts","run_id":self.run,"result_type":"cash_spot","artifact_type":"cash_spot_bundle",
                "strategy_summary":strategy,"time_context":time_context,"annualization":annualization,"default_category":"top_3_sharpe",
                "available_categories":available,"categories":categories,"generated_at":self.now,"source_hashes":hashes,
                "artifact_source_refs":[format!("run_snapshots/{}/canonical_result_bundle.json", self.run)],
                "rows":overview_rows,"benchmark_status":benchmark_status},
            "series":series,"benchmark_series":benchmark_series}))?;
        self.records.push(artifact(self.app, &path, "metrics_overview_payload_json", None, self.canceled)?);
        if request["workflow"]["workflow_id"] == "parameter_matrix" {
            super::matrix::publish(self, matrix, rows)?;
        }
        Ok(())
    }

    pub(super) fn publish_perpetual(
        &mut self,
        requests: &[Value],
        envelope: &Value,
        matrix: &Value,
        summary: &Value,
        hashes: &Value,
    ) -> Result<(), String> {
        use super::perpetual::{children, nav};
        let shared = self.chart.join("shared_series");
        fs::create_dir(&shared).map_err(error)?;
        let output = self.snapshot.join("managed_artifacts/metricstracker");
        fs::create_dir(&output).map_err(error)?;
        let canonical = format!("run_snapshots/{}/canonical_result_bundle.json", self.run);
        let request = &requests[0];
        let clock = &request["data_requirements"]["bar_time"];
        let binding = &request["strategy"]["stream_binding"];
        let stream = |role: &str| {
            clock["streams"]
                .as_array()
                .and_then(|rows| {
                    rows.iter().find(|row| {
                        row["stream_id"] == binding[format!("{role}_stream_id")].clone()
                    })
                })
                .ok_or("Missing bound metrics stream")
        };
        let execution = stream("execution")?;
        let decision = stream("decision")?;
        let time_context = json!({"execution":execution,"decision":decision,"session":clock["session_model"],"timestamp":clock["timestamp_model"]});
        let mut strategy = summary.clone();
        strategy["time_context"] = time_context.clone();
        strategy["strategy_id"] = request["strategy"]["base_strategy_id"].clone();
        strategy["strategy_mode_id"] = request["strategy"]["strategy_mode_id"].clone();
        strategy["symbol"] = request["data_requirements"]["symbols"][0].clone();
        strategy["calendar_id"] = clock["session_model"]["calendar_id"].clone();
        strategy["timezone"] = clock["session_model"]["timezone"].clone();
        for (role, source) in [("execution", execution), ("decision", decision)] {
            strategy[format!("{role}_stream_id")] = source["stream_id"].clone();
            strategy[format!("{role}_bar_spec")] = source["bar_spec"].clone();
        }
        let mut rows = matrix["rows"]
            .as_array()
            .ok_or("Missing perpetual matrix rows")?
            .clone();
        let mut metadata = Vec::with_capacity(rows.len());
        let mut series = Vec::with_capacity(rows.len());
        let mut full_paths = Vec::new();
        let mut annualization = Value::Null;
        for (row, child) in rows.iter_mut().zip(children(envelope)) {
            checkpoint(self.canceled)?;
            let native = &child["perpetual_backtest_result"];
            let id = string(&native["candidate_id"])?;
            let label = row["label"].clone();
            let performance = &native["summary"]["performance"];
            let trade = &native["summary"]["trade_summary"];
            let current = json!({"schema_version":"perpetual_nav_annualization.v1","basis":"shared_account_source_availability",
                "projection_policy":performance["valuation_projection"],"periods_per_year":performance["periods_per_year"],
                "risk_free_rate_annual":performance["risk_free_rate_annual"]});
            if !annualization.is_null() && current != annualization {
                return Err("Perpetual metrics use inconsistent annualization".into());
            }
            annualization = current;
            let result_path = Path::new(string(&native["locator_path"])?)
                .with_file_name("perpetual_backtest_result.v1.json");
            let benchmark = request["data_requirements"]["benchmark"].is_object();
            let mut item = performance
                .as_object()
                .ok_or("Missing perpetual performance")?
                .clone();
            item.extend(json!({"Backtest_id":id,"result_type":"usdt_perpetual","Metrics_kernel":"rust_perpetual_nav_performance.v1",
                "Native_result_hash":child["result_validation"]["result_hash"],"Native_result_path":result_path.to_string_lossy().replace('\\',"/"),
                "Perpetual_performance":performance,"Trade_count":null,"Benchmark_available":false,
                "Benchmark_unavailable_reason":if benchmark {"independent_benchmark_projection_not_supported"} else {"not_requested"},
                "Fill_count":native["summary"]["actual_fills"],"Closed_trade_statistics_available":native["summary"]["closed_trade_statistics_available"],
                "Result_materialization":row["result_materialization"],"Closed_cycle_count":if trade["available"] == true {trade["completed_count"].clone()} else {Value::Null},
                "Closed_cycle_win_rate":trade["completed_cycle_win_rate"],"Closed_cycle_win_rate_reason":trade["completed_cycle_win_rate_reason"],
                "Profit_factor":trade["profit_factor"],"Profit_factor_reason":trade["profit_factor_reason"],
                "Recovery_factor":performance["Observed_recovery_factor"],"Recovery_factor_reason":performance["Observed_recovery_factor_reason"],
                "Ranking_scalar_definitions":{"Profit_factor":trade["profit_factor_definition"],"Recovery_factor":performance["Observed_recovery_factor_definition"]}
            }).as_object().unwrap().clone());
            row["annualization"] = annualization.clone();
            row["label_source"] = json!("canonical_matrix_summary");
            for (target, source) in [
                ("closed_cycle_count", "Closed_cycle_count"),
                ("closed_cycle_win_rate", "Closed_cycle_win_rate"),
                (
                    "closed_cycle_win_rate_reason",
                    "Closed_cycle_win_rate_reason",
                ),
                ("profit_factor", "Profit_factor"),
                ("recovery_factor", "Recovery_factor"),
                ("annualized_std", "Annualized_std"),
                ("std", "Std"),
            ] {
                row[target] = item.get(source).cloned().unwrap_or(Value::Null);
            }
            metadata.push(Value::Object(item));
            let (x, y) = if let Some(path) =
                native["artifacts"]["execution_equity_curve"]["path"].as_str()
            {
                full_paths.push(self.app.join(path));
                nav(full_paths.last().unwrap(), self.canceled)?
            } else {
                (Vec::new(), Vec::new())
            };
            if !x.is_empty() {
                row["date_range_start"] = x[0].clone();
                row["date_range_end"] = x.last().unwrap().clone();
            }
            let reference = self.put("chart_xy", json!({"x":x,"y":y}))?;
            series.push(json!({"backtest_id":id,"label":label,"data_ref":reference}));
        }
        let metadata_path = output.join("perpetual_metadata.json");
        write_json(&metadata_path, &json!(metadata))?;
        self.records.push(artifact(
            self.app,
            &metadata_path,
            "metricstracker_metadata",
            None,
            self.canceled,
        )?);
        if !full_paths.is_empty() {
            let path = output.join("perpetual_metrics.parquet");
            write_perpetual_metrics(&full_paths.iter().map(|p|p.as_path()).collect::<Vec<_>>(), &path, self.canceled)?;
            self.records.push(artifact(
                self.app,
                &path,
                "metricstracker_parquet",
                None,
                self.canceled,
            )?);
        }
        let (available, categories) = categories(&rows);
        strategy["annualization"] = annualization.clone();
        let benchmark = request["data_requirements"]["benchmark"].is_object();
        let path = self.chart.join("metrics_overview_payload.json");
        write_json(
            &path,
            &json!({"schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1","run_id":self.run,
            "payload":{"schema_version":"1.32","contract_id":"lo2cin4bt-app-metrics-overview-payload-v1","projection_source":"validated_json_contracts",
            "run_id":self.run,"result_type":"usdt_perpetual","artifact_type":"perpetual_backtest_bundle","strategy_summary":strategy,
            "time_context":time_context,"annualization":annualization,"default_category":"top_3_sharpe","available_categories":available,
            "categories":categories,"generated_at":self.now,"source_hashes":hashes,"artifact_source_refs":[canonical],"rows":rows,
            "benchmark_status":if benchmark {json!({"status":"unavailable","reason_code":"benchmark_series_unavailable","message":"Benchmark series unavailable."})}
                else {json!({"status":"not_configured","reason_code":"benchmark_not_configured","message":"No benchmark is configured."})}},
            "series":series,"benchmark_series":null}),
        )?;
        self.records.push(artifact(
            self.app,
            &path,
            "metrics_overview_payload_json",
            None,
            self.canceled,
        )?);
        if request["workflow"]["workflow_id"] == "parameter_matrix" {
            super::matrix::publish(self, matrix, &rows)?;
        }
        Ok(())
    }

    fn put(&mut self, kind: &str, data: Value) -> Result<Value, String> {
        let mut content = String::new();
        crate::strategy_compiler::encode(&data, false, &mut content);
        // The existing chart contract includes the kind in a collision hash.
        content.push('\0');
        content.push_str(kind);
        let id = format!("{:x}", Sha256::digest(content.as_bytes()));
        let path = self.chart.join("shared_series").join(format!("{id}.json"));
        if !path.exists() {
            write_json(
                &path,
                &json!({"schema_version":"chart_shared_series.v1",
                "contract_id":"lo2cin4bt.chart_shared_series.v1","run_id":self.run,
                "series_id":id,"kind":kind,"value":data}),
            )?;
            self.records.push(artifact(
                self.app,
                &path,
                "chart_shared_series_json",
                None,
                self.canceled,
            )?);
        }
        Ok(json!({"schema_version":"chart_shared_series_ref.v1","series_id":id,"kind":kind}))
    }

    pub(super) fn publish(
        &mut self,
        config: &Value,
        requests: &[Value],
        matrix: &Value,
        summary: &Value,
        ChartArtifacts { tables, paths, hashes }: ChartArtifacts<'_>,
    ) -> Result<(), String> {
        checkpoint(self.canceled)?;
        fs::create_dir(self.chart.join("shared_series")).map_err(error)?;
        let request = &requests[0];
        let matrix_rows = matrix["rows"].as_array().ok_or("Missing matrix rows")?;
        let equity = display(&self.app.join(string(&paths["execution_equity_curve"])?));
        let raw_clock = &request["data_requirements"]["bar_time"];
        let stream = raw_clock["streams"]
            .as_array()
            .and_then(|rows| rows.iter().find(|row| row["role"] == "execution"))
            .ok_or("No execution stream for metrics")?;
        let decision = raw_clock["streams"]
            .as_array()
            .and_then(|rows| {
                rows.iter().find(|row| {
                    row["stream_id"] == request["strategy"]["stream_binding"]["decision_stream_id"]
                })
            })
            .ok_or("No decision stream for metrics")?;
        let time_context = json!({"execution":stream,"decision":decision,
            "session":raw_clock["session_model"],"timestamp":raw_clock["timestamp_model"]});
        let mut strategy = summary.clone();
        strategy["time_context"] = time_context.clone();
        strategy["strategy_id"] = request["strategy"]["base_strategy_id"].clone();
        strategy["strategy_mode_id"] = request["strategy"]["strategy_mode_id"].clone();
        strategy["symbol"] = json!("X");
        strategy["calendar_id"] = raw_clock["session_model"]["calendar_id"].clone();
        strategy["timezone"] = raw_clock["session_model"]["timezone"].clone();
        for (role, source) in [("execution", stream), ("decision", decision)] {
            strategy[format!("{role}_stream_id")] = source["stream_id"].clone();
            strategy[format!("{role}_bar_spec")] = source["bar_spec"].clone();
        }
        let default_periods = if raw_clock["session_model"]["session_scope"] == "24x7" {
            365
        } else {
            252
        };
        let periods = config["metricstracker"]["time_unit"]
            .as_u64()
            .unwrap_or(default_periods);
        let rate = config["metricstracker"]["risk_free_rate"]
            .as_f64()
            .unwrap_or(0.04);
        let event = matches!(
            stream["bar_spec"]["unit"].as_str(),
            Some("second" | "minute" | "hour")
        );
        let metrics: MetricsParquetFilesInput = serde_json::from_value(json!({
            "metrics":{"parquet_path":equity,"time_unit":periods,"risk_free_rate":rate,
                "time_contract":{"schema_version":"metrics_time_contract.v1","event_time":"Time","session_label":"Session_label",
                "available_at":stream["timestamp_semantics"]["availability_policy"],"timezone":raw_clock["timestamp_model"]["time_standard"],
                "calendar":raw_clock["session_model"]["calendar_id"],"grain":if event {"event"} else {"session"},
                "join_key":if event {"event_time"} else {"session_label"},"projection":if event {"exact_event"} else {"last_accepted_equity_per_session"},
                "periods_per_year":periods}},
            "parquet_filename":"execution_equity_curve_metrics.parquet","metadata_filename":"execution_equity_curve_metrics_metadata.json"
        })).map_err(error)?;
        let export = run_metrics_parquet_files(metrics).map_err(error)?;
        let metrics_path = Path::new(string(&export["parquet_path"])?);
        let metadata_path = Path::new(string(&export["metadata_path"])?);
        for (path, kind) in [
            (metrics_path, "metricstracker_parquet"),
            (metadata_path, "metricstracker_metadata"),
        ] {
            self.records
                .push(artifact(self.app, path, kind, None, self.canceled)?);
        }
        let metadata = read_json(metadata_path)?;
        let metadata = metadata.as_array().ok_or("Invalid metrics metadata")?;
        if metadata.len() != requests.len() {
            return Err("Metrics candidate count differs".into());
        }
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(metrics_path).map_err(error)?,
        )
        .map_err(error)?
        .build()
        .map_err(error)?;
        let mut curves = std::collections::BTreeMap::<String, (Vec<Value>, Vec<Value>)>::new();
        for batch in reader {
            checkpoint(self.canceled)?;
            let batch = batch.map_err(error)?;
            let time = batch
                .column_by_name("Time")
                .ok_or("Missing equity timestamps")?;
            let nav = batch
                .column_by_name("Equity_value")
                .ok_or("Missing equity values")?;
            let ids = batch
                .column_by_name("Backtest_id")
                .ok_or("Missing metrics row identity")?;
            for index in 0..batch.num_rows() {
                let id = crate::detail::detail_arrow_value(ids.as_ref(), index)?;
                let (times, equity) = curves.entry(string(&id)?.to_owned()).or_default();
                times.push(crate::detail::detail_arrow_value(time.as_ref(), index)?);
                equity.push(crate::detail::detail_arrow_value(nav.as_ref(), index)?);
            }
        }
        let annualization = &metadata[0]["Annualization"];
        let canonical = format!("run_snapshots/{}/canonical_result_bundle.json", self.run);
        let mut rows = Vec::with_capacity(requests.len());
        let mut series = Vec::with_capacity(requests.len());
        let mut review_rows = Vec::with_capacity(requests.len());
        for request in requests {
            let id = string(&request["strategy"]["strategy_id"])?;
            let matrix_row = matrix_rows
                .iter()
                .find(|row| row["backtest_id"] == id)
                .ok_or("Matrix candidate identity differs")?;
            let metrics = metadata
                .iter()
                .find(|row| row["Backtest_id"] == id)
                .ok_or("Metrics candidate identity differs")?;
            let (times, equity) = curves.remove(id).ok_or("Missing candidate equity")?;
            let mut row = matrix_row.clone();
            let fields = row.as_object_mut().ok_or("Invalid metrics row")?;
            for (name, value) in metrics.as_object().ok_or("Invalid metrics metadata")? {
                let target = if name == "Annualized_return (CAGR)" {
                    "cagr".into()
                } else if name == "BAH_Annualized_return (CAGR)" {
                    "bah_cagr".into()
                } else {
                    name.to_ascii_lowercase()
                };
                if !value.is_null() {
                    fields.insert(target, value.clone());
                }
            }
            row["date_range_start"] = times.first().cloned().ok_or("No equity observations")?;
            row["date_range_end"] = times.last().cloned().unwrap();
            let reference = self.put("chart_xy", json!({"x":times,"y":equity}))?;
            series.push(json!({"backtest_id":id,"label":id,"data_ref":reference}));
            let candidate_tables = tables
                .get(id)
                .and_then(Value::as_object)
                .ok_or("Missing candidate detail tables")?;
            let audit =
                self.publish_detail(id, request, &row, &strategy, candidate_tables, hashes)?;
            if request["workflow"]["workflow_id"] == "parameter_matrix" {
                let mut review = matrix_row.clone();
                for metric in ["calmar", "sortino"] {
                    review[metric] = row[metric].clone();
                }
                for (key, value) in audit {
                    review[key] = value;
                }
                review_rows.push(review);
            }
            rows.push(row);
        }
        if !curves.is_empty() {
            return Err("Metrics contain unrequested candidates".into());
        }
        let (available, categories) = categories(&rows);
        let index = json!({
            "schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1","run_id":self.run,
            "payload":{
                "schema_version":"1.32","contract_id":"lo2cin4bt-app-metrics-overview-payload-v1","projection_source":"validated_json_contracts",
                "run_id":self.run,"result_type":"portfolio","artifact_type":"multi_asset_portfolio_matrix_bundle",
                "strategy_summary":strategy,"time_context":time_context,"annualization":annualization,
                "default_category":"top_3_sharpe","available_categories":available,
                "categories":categories,"generated_at":self.now,
                "benchmark_status":{"status":"not_configured","reason_code":"benchmark_not_configured","message":"No benchmark is configured."},
                "source_hashes":hashes,"artifact_source_refs":[canonical],"rows":rows,
                "portfolio":{"summary":rows[0],"matrix_summary":{"row_count":rows.len(),"variant_count":rows.len(),"retained_result_count":matrix["retained_result_count"],
                    "compact_result_count":matrix["compact_result_count"],"coverage":"all_candidates"},"run_count":rows.len(),
                    "run_detail_endpoint_template":format!("/api/app/metrics/{}/portfolio-runs/{{candidate_id}}",self.run)}
            },
            "series":series,"benchmark_series":null
        });
        let path = self.chart.join("metrics_overview_payload.json");
        write_json(&path, &index)?;
        self.records.push(artifact(
            self.app,
            &path,
            "metrics_overview_payload_json",
            None,
            self.canceled,
        )?);
        if request["workflow"]["workflow_id"] == "parameter_matrix" {
            super::matrix::publish(self, matrix, &review_rows)?;
        }
        Ok(())
    }

    fn publish_detail(
        &mut self,
        candidate: &str,
        request: &Value,
        row: &Value,
        strategy: &Value,
        tables: &Map<String, Value>,
        hashes: &Value,
    ) -> Result<Map<String, Value>, String> {
        let canonical = format!("run_snapshots/{}/canonical_result_bundle.json", self.run);
        let context = json!({
            "run_id":self.run,"backtest_id":candidate,"label":candidate,"asset":"PORTFOLIO","result_type":"portfolio",
            "time":[],"session_labels":[],"open":[],"high":[],"low":[],"close":[],"equity":[],
            "strategy_summary":strategy,"parameter_summary":request["workflow"]["resolved_parameters"],
            "data_quality":{"expected_symbols":request["data_requirements"]["symbols"],
                "loaded_symbols":request["data_requirements"]["symbols"],"missing_symbols":[]},
            "metrics_matrix":row,"source_hashes":hashes,"artifact_source_refs":[canonical],"generated_at":self.now
        });
        let mut detail = crate::detail::project_columnar_backtest_detail_for_storage(
            serde_json::from_value(json!({
                "context":context,"columnar_source":{"run_id":self.run,"candidate_id":candidate,
                    "managed_root":self.snapshot.join("managed_artifacts"),"tables":tables},
                "response_budget":{"curve_limit":2000,"initial_row_limit":50}
            }))
            .map_err(error)?,
        )?;
        detail["projection_revision"] = json!("indexed_detail.v3");
        let audit = super::matrix::interval_metrics(&detail["rebalance_rows"]);
        let mut refs = Map::new();
        let mut shared = Map::new();
        if let Some(data) = detail
            .as_object_mut()
            .and_then(|row| row.remove("ohlc_by_asset"))
        {
            shared.insert(
                "ohlc_by_asset".to_owned(),
                self.put("backtest_detail.ohlc_by_asset", data)?,
            );
        }
        for &field in CURVES.iter().chain(TABLES) {
            let Some(Value::Array(rows)) = detail.as_object_mut().and_then(|row| row.remove(field))
            else {
                continue;
            };
            let mut pages = Map::new();
            for (i, page) in rows.chunks(500).enumerate() {
                let num = i + 1;
                pages.insert(
                    num.to_string(),
                    self.put(
                        &format!("backtest_detail.section.{field}.page.{num}"),
                        json!(page),
                    )?,
                );
            }
            let mut descriptor = json!({"schema_version":"backtest_detail_section_ref.v2",
                "row_count":rows.len(),"page_size":500,"page_refs":pages});
            if CURVES.contains(&field) {
                let kind = format!("backtest_detail.section.{field}.sample");
                let sample = if rows.len() > 2000 {
                    (0..2000)
                        .map(|i| {
                            &rows[(i as f64 * (rows.len() - 1) as f64 / 1999.0).round_ties_even()
                                as usize]
                        })
                        .cloned()
                        .collect()
                } else {
                    rows
                };
                descriptor["sample_ref"] = self.put(&kind, json!(sample))?;
                descriptor["sample_kind"] = json!(kind);
            }
            refs.insert(field.into(), descriptor);
        }
        let path = self.chart.join(format!(
            "backtest_detail_{:x}.json",
            Sha256::digest(candidate.as_bytes())
        ));
        write_json(
            &path,
            &json!({"schema_version":"backtest_detail_index.v2",
            "contract_id":"lo2cin4bt.backtest_detail_index.v2","run_id":self.run,"backtest_id":candidate,
            "payload":detail,"section_refs":refs,"shared_series_refs":shared}),
        )?;
        self.records.push(artifact(
            self.app,
            &path,
            "backtest_detail_bundle_json",
            Some(candidate),
            self.canceled,
        )?);
        Ok(audit)
    }
}

pub(super) fn ranked<'a>(rows: &'a [Value], metric: &str) -> Vec<&'a Value> {
    let mut ranked: Vec<_> = rows.iter().filter(|row| row[metric].is_number()).collect();
    ranked.sort_by(|left, right| {
        right[metric]
            .as_f64()
            .unwrap()
            .partial_cmp(&left[metric].as_f64().unwrap())
            .unwrap()
            .then_with(|| {
                left["backtest_id"]
                    .as_str()
                    .cmp(&right["backtest_id"].as_str())
            })
    });
    ranked
}

fn categories(rows: &[Value]) -> (Vec<Value>, Map<String, Value>) {
    let mut categories = Map::new();
    let available: Vec<_> = [
        ("sharpe", "Top 3 Sharpe", "sharpe"),
        ("return", "Top 3 Return", "total_return"),
        ("cagr", "Top 3 CAGR", "cagr"),
        ("calmar", "Top 3 Calmar", "calmar"),
        ("sortino", "Top 3 Sortino", "sortino"),
        (
            "recovery_factor",
            "Top 3 Recovery Factor",
            "recovery_factor",
        ),
        (
            "information_ratio",
            "Top 3 Information Ratio",
            "information_ratio",
        ),
        ("profit_factor", "Top 3 Profit Factor", "profit_factor"),
        ("lowest_mdd", "Top 3 Lowest MDD", "max_drawdown"),
        ("excess_return", "Top 3 Excess Return", "excess_return"),
    ]
    .into_iter()
    .map(|(key, label, metric)| {
        let id = format!("top_3_{key}");
        categories.insert(
            id.clone(),
            json!(ranked(rows, metric)
                .into_iter()
                .take(3)
                .map(|row| &row["backtest_id"])
                .collect::<Vec<_>>()),
        );
        json!({"id":id,"label":label})
    })
    .collect();
    (available, categories)
}

fn write_perpetual_metrics(
    sources: &[&Path],
    destination: &Path,
    canceled: &dyn Fn() -> bool,
) -> Result<(), String> {
    use parquet::arrow::{arrow_reader::ParquetRecordBatchReaderBuilder, ArrowWriter};
    use parquet::basic::{Compression, ZstdLevel};
    use parquet::file::properties::WriterProperties;
    checkpoint(canceled)?;
    if let [source] = sources {
        fs::copy(source, destination).map_err(error)?;
        return checkpoint(canceled);
    }
    let reader = |path: &Path| {
        ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(error)?).map_err(error)
    };
    let schema = reader(sources[0])?.schema().clone();
    let properties = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .build();
    let mut writer = ArrowWriter::try_new(
        File::create_new(destination).map_err(error)?,
        schema.clone(),
        Some(properties),
    )
    .map_err(error)?;
    for path in sources {
        let input = reader(path)?;
        if input.schema() != &schema {
            return Err("Perpetual metrics schema differs across candidates".into());
        }
        for batch in input.with_batch_size(16_384).build().map_err(error)? {
            checkpoint(canceled)?;
            writer.write(&batch.map_err(error)?).map_err(error)?;
        }
    }
    writer.close().map_err(error)?;
    Ok(())
}
