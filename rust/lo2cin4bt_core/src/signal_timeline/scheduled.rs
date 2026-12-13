//! One timeline, validation pass and spool at a time. The matrix shares a
//! single canonical writer. Restart evidence never replaces continuous fills.
use super::*;
use serde_json::json;
use std::io::{BufWriter, Write};

pub(crate) struct ScheduledCandidate {
    pub assets: Vec<String>,
    pub actions: Vec<[Vec<TimelineActionInput>; 2]>,
    pub anchor: Option<String>,
    pub audit: Vec<Value>,
    pub id: String,
    pub parameters: BTreeMap<String, String>,
}

pub(crate) struct ScheduledBatch {
    config: std::sync::Arc<TimelineAccountingConfig>,
    matrix: bool,
    years: Option<u32>,
    results: Vec<SingleAssetSignalCompactResult>,
    decisions: Value,
    receipts: Value,
    // Keep large replay ledgers out of the in-memory matrix response.
    receipt_stream: Option<BufWriter<fs::File>>,
    writer: Option<StreamingArtifactWriter>,
}

fn export(e: impl ToString) -> SignalTimelineError {
    SignalTimelineError::ArtifactExport(e.to_string())
}

impl ScheduledBatch {
    pub fn new(
        config: TimelineAccountingConfig,
        count: usize,
        matrix: bool,
        years: Option<u32>,
        directory: Option<&str>,
        run_id: &str,
    ) -> Result<Self, SignalTimelineError> {
        let writer = directory
            .map(|dir| StreamingArtifactWriter::new(dir, run_id, count))
            .transpose()?;
        let receipt_stream = if let Some(w) = writer.as_ref().filter(|_| matrix && years.is_some())
        {
            let file =
                fs::File::create_new(w.stage_root.join("weight_receipts.json")).map_err(export)?;
            Some(BufWriter::new(file))
        } else {
            None
        };
        Ok(Self {
            config: std::sync::Arc::new(config),
            matrix,
            years,
            results: Vec::with_capacity(count),
            decisions: json!({}),
            receipts: json!({}),
            receipt_stream,
            writer,
        })
    }

    pub fn append(
        &mut self,
        candidate: ScheduledCandidate,
        dates: &[String],
        open: &BTreeMap<String, Vec<f64>>,
        close: &BTreeMap<String, Vec<f64>>,
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(&str, usize),
    ) -> Result<(), SignalTimelineError> {
        let ScheduledCandidate {
            assets,
            actions,
            anchor,
            audit,
            id,
            parameters,
        } = candidate;
        let index = self.results.len();
        if (!self.matrix && index > 0) || self.decisions.get(&id).is_some() {
            return Err(export("Duplicate or incompatible scheduled candidate"));
        }
        let returns = session_returns_by_asset(&assets, open, close)?;
        let context =
            checkpoint_recipes::MultiAssetCheckpointContext::new(assets, dates.to_vec(), returns);
        let input =
            context.scheduled(self.config.clone(), actions, anchor.as_ref().map(|_| close))?;
        let receipts = self
            .years
            .map(|years| {
                crate::timeline::weight_replay::verify_restarts(&input, years, canceled, progress)
            })
            .transpose()?;
        let spool = self
            .writer
            .as_ref()
            .map(|w| w.candidate_spool_path(index))
            .transpose()?;
        let result = financial_result::CandidateFinancialResult::run(
            input,
            spool.as_deref(),
            canceled,
            progress,
        )?;
        if let Some(replay) = receipts {
            let rows = replay["daily"]
                .as_array()
                .ok_or_else(|| export("Missing restart days"))?;
            if rows.len() != result.daily_events().len() {
                return Err(export("Restart day count differs"));
            }
            for (i, (row, day)) in rows.iter().zip(result.daily_events()).enumerate() {
                if canceled() {
                    return Err(SignalTimelineError::Canceled);
                }
                if *row != serde_json::to_value(day).map_err(export)? {
                    return Err(export(format!("Restart daily ledger diverged at row {i}")));
                }
            }
            if let Some(stream) = &mut self.receipt_stream {
                stream
                    .write_all(if index == 0 { b"{" } else { b"," })
                    .map_err(export)?;
                serde_json::to_writer(&mut *stream, &id).map_err(export)?;
                stream.write_all(b":").map_err(export)?;
                serde_json::to_writer(stream, &replay).map_err(export)?;
            } else if self.matrix {
                self.receipts[&id] = replay;
            } else {
                self.receipts = replay;
            }
        }
        if self.matrix {
            self.decisions[&id] = Value::Array(audit);
        } else {
            self.decisions = Value::Array(audit);
        }
        let compact = result.compact_with_anchor(
            id,
            parameters,
            &self.config,
            self.writer.is_none(),
            anchor.as_deref(),
        )?;
        if let Some(w) = self.writer.as_mut() {
            result.append(w, index, &compact.candidate_id, canceled, progress)?;
        }
        result.release(progress)?;
        self.results.push(compact);
        Ok(())
    }

    pub fn finish(
        self,
        canceled: &dyn Fn() -> bool,
        progress: &dyn Fn(&str, usize),
    ) -> Result<Value, SignalTimelineError> {
        let streamed = self.receipt_stream.is_some();
        if let Some(mut stream) = self.receipt_stream {
            stream.write_all(b"}").map_err(export)?;
            stream.flush().map_err(export)?;
        }
        let artifact_bundle = self
            .writer
            .map(|w| w.finish_with_progress(canceled, progress))
            .transpose()?;
        let mut response = serde_json::to_value(SingleAssetSignalBatchSummary {
            candidate_count: self.results.len(),
            results: self.results,
            artifact_bundle,
            trusted_timelines: Vec::new(),
        })
        .map_err(export)?;
        response["allocation_decisions"] = self.decisions;
        if streamed {
            response["weight_receipts_file"] = json!("weight_receipts.json");
        } else if self.years.is_some() {
            response["weight_receipts"] = self.receipts;
        }
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn restart_carries_holdings_without_fills_and_restarts_only_local_position_ids() {
        let dates = [
            "2022-12-28",
            "2022-12-29",
            "2022-12-30",
            "2023-01-03",
            "2023-01-04",
            "2023-01-05",
        ]
        .map(str::to_owned);
        let prices = BTreeMap::from([("AAA".into(), vec![100., 103., 102., 106., 107., 105.])]);
        let actions = [Some(1.), Some(0.), Some(1.), None, Some(0.), Some(1.)]
            .into_iter()
            .map(|w| {
                [
                    w.map(|weight| TimelineActionInput {
                        action: "set_target_weights".into(),
                        target_weights: BTreeMap::from([("AAA".into(), weight)]),
                        reason: None,
                    })
                    .into_iter()
                    .collect(),
                    vec![],
                ]
            })
            .collect();
        let config = TimelineAccountingConfig {
            sparse_weights: true,
            cost_rate: 0.001,
            ..Default::default()
        };
        let mut batch = ScheduledBatch::new(config, 1, false, Some(1), None, "restart").unwrap();
        batch
            .append(
                ScheduledCandidate {
                    assets: vec!["AAA".into()],
                    actions,
                    anchor: Some("2022-12-27".into()),
                    audit: vec![],
                    id: "restart:single_backtest:fixed".into(),
                    parameters: BTreeMap::new(),
                },
                &dates,
                &prices,
                &prices,
                &|| false,
                &|_, _| {},
            )
            .unwrap();
        let result = batch.finish(&|| false, &|_, _| {}).unwrap();
        let timeline = &result["results"][0]["timeline"];
        let local = &result["weight_receipts"];
        assert_eq!(local["daily"], timeline["daily_events"]);
        let restart = &local["segments"][1];
        assert_eq!(restart["prior_close"], local["daily"][2]);
        assert_eq!(
            restart["opening_equity"],
            local["daily"][2]["equity_after_trade"]
        );
        assert_eq!(restart["prior_close"]["target_weights"]["AAA"], 1.0);
        assert_eq!(local["daily"][3]["trade_cost"], 0.0);
        assert_eq!(local["daily"][3]["turnover"], 0.0);
        let tables = &timeline["result_tables"];
        assert_eq!(
            tables["equity_curve"][1].get("Weight_AAA"),
            Some(&Value::Null)
        );
        assert_eq!(local["daily"][1]["target_weights"], json!({}));
        assert_eq!(local["position_id_scope"], "segment");
        let continuous = tables["asset_fill_ledger"].as_array().unwrap();
        let receipts = local["fills"].as_array().unwrap();
        assert_eq!((continuous.len(), receipts.len()), (5, 5));
        for (a, b) in continuous.iter().zip(receipts) {
            for field in [
                "Time",
                "Asset",
                "Before_weight",
                "Target_weight",
                "Filled_delta",
                "Pre_fill_equity",
                "Filled_notional",
                "Allocated_cost",
            ] {
                assert_eq!(a[field], b[field], "{field}");
            }
        }
        assert_eq!(continuous[3]["Closed_trade_id"], "position_2");
        assert_eq!(receipts[3]["Closed_trade_id"], "position_1");
        assert_eq!(continuous[4]["Opened_trade_id"], "position_3");
        assert_eq!(receipts[4]["Opened_trade_id"], "position_2");
    }
}
