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

pub(super) struct Charts<'a> {
    pub app: &'a Path,
    pub chart: &'a Path,
    pub snapshot: &'a Path,
    pub run: &'a str,
    pub candidate: &'a str,
    pub now: &'a str,
    pub canceled: &'a dyn Fn() -> bool,
    pub records: &'a mut Vec<Value>,
}

pub(super) fn string(value: &Value) -> Result<&str, String> {
    value.as_str().ok_or_else(|| "Missing result string".into())
}

impl Charts<'_> {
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
        request: &Value,
        matrix_row: &Value,
        summary: &Value,
        tables: &Map<String, Value>,
        paths: &Value,
        hashes: &Value,
    ) -> Result<(), String> {
        checkpoint(self.canceled)?;
        fs::create_dir(self.chart.join("shared_series")).map_err(error)?;
        let equity = string(&paths["execution_equity_curve"])?;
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
        let metrics = &metadata[0];
        if metrics["Backtest_id"] != self.candidate {
            return Err("Metrics candidate identity differs".into());
        }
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
        let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
            File::open(metrics_path).map_err(error)?,
        )
        .map_err(error)?
        .build()
        .map_err(error)?;
        let mut times = Vec::new();
        let mut equity = Vec::new();
        for batch in reader {
            checkpoint(self.canceled)?;
            let batch = batch.map_err(error)?;
            let time = batch
                .column_by_name("Time")
                .ok_or("Missing equity timestamps")?;
            let nav = batch
                .column_by_name("Equity_value")
                .ok_or("Missing equity values")?;
            for index in 0..batch.num_rows() {
                times.push(crate::detail::detail_arrow_value(time.as_ref(), index)?);
                equity.push(crate::detail::detail_arrow_value(nav.as_ref(), index)?);
            }
        }
        row["date_range_start"] = times.first().cloned().ok_or("No equity observations")?;
        row["date_range_end"] = times.last().cloned().unwrap();
        let annualization = &metrics["Annualization"];
        let canonical = display(&self.snapshot.join("canonical_result_bundle.json"));
        let reference = self.put("chart_xy", json!({"x":times,"y":equity}))?;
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
                if row[metric].is_number() {
                    json!([self.candidate])
                } else {
                    json!([])
                },
            );
            json!({"id":id,"label":label})
        })
        .collect();
        let index = json!({
            "schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1","run_id":self.run,
            "payload":{
                "schema_version":"1.32","contract_id":"lo2cin4bt-app-metrics-overview-payload-v1","projection_source":"validated_json_contracts",
                "run_id":self.run,"result_type":"portfolio","artifact_type":"multi_asset_portfolio_matrix_bundle",
                "strategy_summary":strategy,"time_context":time_context,"annualization":annualization,
                "default_category":"top_3_sharpe","available_categories":available,
                "categories":categories,"generated_at":self.now,
                "benchmark_status":{"status":"not_configured","reason_code":"benchmark_not_configured","message":"No benchmark is configured."},
                "source_hashes":hashes,"artifact_source_refs":[canonical],"rows":[row],
                "portfolio":{"summary":row,"matrix_summary":{"row_count":1,"variant_count":1,"retained_result_count":1,
                    "compact_result_count":0,"coverage":"all_candidates"},"run_count":1,
                    "run_detail_endpoint_template":format!("/api/app/metrics/{}/portfolio-runs/{{candidate_id}}",self.run)}
            },
            "series":[{"backtest_id":self.candidate,"label":self.candidate,"data_ref":reference}],"benchmark_series":null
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
        let context = json!({
            "run_id":self.run,"backtest_id":self.candidate,"label":self.candidate,"asset":"PORTFOLIO","result_type":"portfolio",
            "time":[],"session_labels":[],"open":[],"high":[],"low":[],"close":[],"equity":[],
            "strategy_summary":strategy,"parameter_summary":request["workflow"]["resolved_parameters"],
            "data_quality":{"expected_symbols":request["data_requirements"]["symbols"],
                "loaded_symbols":request["data_requirements"]["symbols"],"missing_symbols":[]},
            "metrics_matrix":row,"source_hashes":hashes,"artifact_source_refs":[canonical],"generated_at":self.now
        });
        let mut detail = crate::detail::project_columnar_backtest_detail_for_storage(serde_json::from_value(json!({
            "context":context,"columnar_source":{"run_id":self.run,"candidate_id":self.candidate,
                "managed_root":self.snapshot.join("managed_artifacts"),"tables":tables},
            "response_budget":{"curve_limit":2000,"initial_row_limit":50}
        })).map_err(error)?)?;
        detail["projection_revision"] = json!("indexed_detail.v3");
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
        let path = self.chart.join("backtest_detail.json");
        write_json(
            &path,
            &json!({"schema_version":"backtest_detail_index.v2",
            "contract_id":"lo2cin4bt.backtest_detail_index.v2","run_id":self.run,"backtest_id":self.candidate,
            "payload":detail,"section_refs":refs,"shared_series_refs":shared}),
        )?;
        self.records.push(artifact(
            self.app,
            &path,
            "backtest_detail_bundle_json",
            Some(self.candidate),
            self.canceled,
        )?);
        Ok(())
    }
}
