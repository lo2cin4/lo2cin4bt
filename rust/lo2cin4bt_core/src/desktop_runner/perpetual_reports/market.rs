//! The chart and comparison both use the candidate's committed execution clock.
use super::*;
use crate::desktop_runner::backtest::publication::{nanos, table};
use crate::plot;

impl Source<'_> {
    pub(super) fn market(&self, entry: &Value, view: &str) -> Result<Value, String> {
        let reference = view == "market-price-reference";
        let unavailable = |reason: &str| {
            if reference {
                json!({"schema_version":"market_price_reference.v1","run_id":self.run,
                    "candidate_id":self.candidate,"available":false,"tradable":false,
                    "reason":reason,"display_points":[]})
            } else {
                json!({"available":false,"reason":reason})
            }
        };
        if self.result["result_materialization"] == "summary_only" {
            return Ok(unavailable("summary_only_replay_required"));
        }
        let manifest = one(self.records, |r| {
            r["relative_path"] == entry["market_data_bundle_manifest"]
        })?;
        let path = record_path(self.root, manifest, self.canceled)?;
        let bundle = read_json(&path)?;
        if bundle["schema_version"] != "market_data_bundle.v3"
            || bundle["seal"]["state"] != "sealed"
            || bundle["seal"]["content_hash"] != self.result["source_content_hash"]
            || bundle["bundle_id"] != self.result["source_bundle_id"]
        {
            return Err("Market report source differs from the selected account".into());
        }
        let input_file = |spec: &Value| {
            let file = spec["path"].as_str().ok_or("Missing market table")?;
            let base = path.parent().ok_or("Missing market directory")?;
            let relative = super::super::selected_replay::relative(self.root, &base.join(file))?;
            let record = one(self.records, |r| {
                r["relative_path"] == relative && r["row_count"] == spec["row_count"]
            })?;
            Ok::<_, String>((record, record_path(self.root, record, self.canceled)?))
        };
        let valuation = &self.result["artifacts"][VALUATIONS];
        if valuation["row_count"].as_u64().is_none_or(|n| n > 250_000) {
            return Ok(unavailable("valuation_budget_exceeded"));
        }
        let valuations = self.table(
            VALUATIONS,
            &[
                "observation_time_ns",
                "session_label",
                "opening_equity_anchor",
                "equity_atoms",
            ],
        )?;
        if reference {
            let features = rows(&bundle["reference_streams"])?;
            let Some(feature) = features.iter().find(|f| {
                f["feature_id"]
                    .as_str()
                    .is_some_and(|id| id.starts_with("benchmark_"))
            }) else {
                return Ok(unavailable("market_price_reference_not_configured"));
            };
            let id = feature["feature_id"]
                .as_str()
                .ok_or("Missing reference identity")?;
            let (record, path) = input_file(&bundle["tables"]["reference_rows"][id])?;
            let references = table(&path, &["value","event_timestamp","available_timestamp","source_session_label"],self.canceled)?
                .into_iter().map(|row| Ok(json!({"value":row["value"],"source_session_label":row["source_session_label"],
                    "event_time_ns":nanos(&row["event_timestamp"])?,"available_time_ns":nanos(&row["available_timestamp"])?})))
                .collect::<Result<Vec<_>, String>>()?;
            let age = crate::engine_request::parse_external_feature_max_age_ns(
                feature["availability_identity"]["max_age"]
                    .as_str()
                    .ok_or("Missing reference age")?,
            )
            .map_err(error)?;
            let payload = json!({"run_id":self.run,"candidate_id":self.candidate,"feature_id":id,
                "provider":feature["source"]["provider_id"],"symbol":feature["source"]["symbol"],
                "reference_source_hash":record["content_hash"],"valuation_source_hash":valuation["sha256"],
                "max_age_ns":age.to_string(),"valuations":valuations,"references":references});
            return serde_json::to_value(
                crate::market_price_reference::project_market_price_reference(
                    serde_json::from_value(payload).map_err(error)?,
                )?,
            )
            .map_err(error);
        }
        let (execution, path) = input_file(&bundle["tables"]["execution_rows"])?;
        let account = &self.result["execution_spec"]["account"];
        let symbol = &account["identity"]["instrument"];
        let mut bars = Vec::new();
        let mut clock = valuations
            .iter()
            .filter(|v| v["opening_equity_anchor"] == false)
            .peekable();
        for row in table(
            &path,
            &[
                "symbol",
                "available_timestamp",
                "event_timestamp",
                "open",
                "high",
                "low",
                "close",
            ],
            self.canceled,
        )? {
            let available = nanos(&row["available_timestamp"])?;
            if row["symbol"] != *symbol
                || clock
                    .peek()
                    .is_none_or(|v| v["observation_time_ns"] != available)
            {
                continue;
            }
            clock.next();
            let time = nanos(&row["event_timestamp"])?;
            let price = |key: &str| row[key].as_f64().ok_or("Missing execution price");
            bars.push(plot::PriceChartBar {
                start_time_ns: time.clone(),
                end_time_ns: time,
                open: price("open")?,
                high: price("high")?,
                low: price("low")?,
                close: price("close")?,
                source_row_count: 1,
            });
        }
        if clock.next().is_some() || bars.is_empty() {
            return Err("Execution prices do not cover the selected valuations".into());
        }
        let count = bars.len();
        let bars = plot::aggregate_price_bars(&bars);
        let mut markers = self.table(
            FILLS,
            &[
                "fill_id",
                "event_time_ns",
                "price_atoms",
                "side",
                "order_id",
                "open_cycle_id",
                "close_cycle_id",
            ],
        )?;
        let fills = markers.len();
        let limit = plot::MAX_PRICE_CHART_MARKERS;
        if fills > limit {
            markers = (0..limit)
                .map(|i| markers[i * (fills - 1) / (limit - 1)].clone())
                .collect();
        }
        let records = [
            manifest,
            execution,
            self.record("perpetual_valuation_series.v1")?,
            self.record("perpetual_fills.v1")?,
        ];
        let hashes = records.map(|r| {
            r["content_hash"]
                .as_str()
                .unwrap_or_default()
                .trim_start_matches("sha256:")
        });
        let payload = json!({"run_id":self.run,"chart_type":"perpetual_price","title":symbol,"x_axis":"UTC",
            "y_axis":"Execution price","generated_at":entry["completed_at"],
            "source_hashes":hashes,"artifact_source_refs":records.map(|r| &r["relative_path"]),
            "price_chart":{"candidate_id":self.candidate,"instrument":symbol,"price_scale":account["scales"]["price_scale"],
                "source":{"bundle_id":bundle["bundle_id"],"content_hash":bundle["seal"]["content_hash"]},
                "original_bar_count":count,"displayed_bar_count":bars.len(),"original_fill_count":fills,
                "displayed_fill_count":markers.len(),"display_mode":"aggregated_bars_native_fills","bars":bars,"markers":markers},
            "series":[{"series_id":self.candidate,"label":symbol,"x":bars.iter().map(|bar| &bar.end_time_ns).collect::<Vec<_>>(),
                "y":bars.iter().map(|bar| bar.close).collect::<Vec<_>>()}]});
        serde_json::to_value(
            plot::project_plot_bundle(serde_json::from_value(payload).map_err(error)?)
                .map_err(error)?,
        )
        .map_err(error)
    }
}
