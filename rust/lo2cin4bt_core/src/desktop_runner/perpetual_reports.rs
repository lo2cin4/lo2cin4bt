//! Project specialized views from committed, candidate-owned perpetual artifacts.
use std::collections::BTreeMap;
use std::fs::File;
use std::path::{Path, PathBuf};

use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};

use super::backtest::publication::{comparison_terms, ACCOUNT_FILE};
use super::selected_replay::{
    display, fenced, load_package, measure, one, read_json, record_path, rows,
};
use crate::perpetual_benchmark_report::{self, Account, PairInput};
use crate::saved_result_path::snapshot_relative;

mod market;

const CYCLES: &str = "perpetual_trade_cycles";
const FILLS: &str = "perpetual_fills";
const VALUATIONS: &str = "perpetual_valuation_series";

fn error(error: impl std::fmt::Display) -> String {
    error.to_string()
}

fn fields(row: &Value, names: &[&str]) -> Value {
    Value::Object(
        names
            .iter()
            .map(|name| ((*name).into(), row[*name].clone()))
            .collect(),
    )
}

struct Source<'a> {
    root: &'a Path,
    run: &'a str,
    candidate: &'a str,
    records: &'a [Value],
    refs: &'a [Value],
    result: Value,
    canceled: &'a dyn Fn() -> bool,
}

impl Source<'_> {
    fn record(&self, kind: &str) -> Result<&Value, String> {
        one(self.records, |row| {
            row["artifact_type"] == kind
                && row["candidate_id"] == self.candidate
                && self.refs.contains(&row["relative_path"])
        })
    }

    fn table(&self, role: &str, columns: &[&str]) -> Result<Vec<Value>, String> {
        let record = self.record(&format!("{role}.v1"))?;
        let reference = &self.result["artifacts"][role];
        self.table_record(record, reference, self.candidate, columns)
    }

    fn table_record(
        &self,
        record: &Value,
        reference: &Value,
        candidate: &str,
        columns: &[&str],
    ) -> Result<Vec<Value>, String> {
        let path = record_path(self.root, record, self.canceled)?;
        if snapshot_relative(reference["path"].as_str().unwrap_or_default(), self.run)
            .is_none_or(|relative| relative != record["relative_path"])
            || reference["sha256"] != record["content_hash"]
            || reference["row_count"] != record["row_count"]
        {
            return Err("Perpetual report table identity differs".into());
        }
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(error)?)
            .map_err(error)?;
        if reader.metadata().file_metadata().num_rows()
            != record["row_count"]
                .as_i64()
                .ok_or("Invalid report row count")?
        {
            return Err("Perpetual report table count differs".into());
        }
        let projection = ["Backtest_id"]
            .into_iter()
            .chain(columns.iter().copied())
            .map(|key| reader.schema().index_of(key).map_err(error))
            .collect::<Result<Vec<_>, _>>()?;
        let mask = ProjectionMask::roots(reader.parquet_schema(), projection);
        let mut result = Vec::new();
        for batch in reader.with_projection(mask).build().map_err(error)? {
            if (self.canceled)() {
                return Err("Report canceled".into());
            }
            let batch = batch.map_err(error)?;
            for index in 0..batch.num_rows() {
                let get = |name| {
                    crate::detail::detail_arrow_value(
                        batch
                            .column_by_name(name)
                            .ok_or("Missing report column")?
                            .as_ref(),
                        index,
                    )
                };
                if get("Backtest_id")? != candidate {
                    return Err("Perpetual report row owner differs".into());
                }
                let row = columns
                    .iter()
                    .map(|&name| Ok((name.to_owned(), get(name)?)))
                    .collect::<Result<Map<String, Value>, String>>()?;
                result.push(Value::Object(row));
            }
        }
        Ok(result)
    }

    fn benchmark_file(&self, path: &Value) -> Result<&Value, String> {
        let path = path.as_str().ok_or("Missing benchmark account file")?;
        let relative = snapshot_relative(path, self.run).ok_or("Invalid benchmark account file")?;
        let prefix = format!(
            "run_snapshots/{}/managed_artifacts/benchmark_accounts/",
            self.run
        );
        if !relative.starts_with(&prefix) {
            return Err("Benchmark account file owner differs".into());
        }
        one(self.records, |record| {
            record["artifact_type"] == ACCOUNT_FILE
                && record["relative_path"] == relative
                && record["candidate_id"].is_null()
        })
    }

    fn benchmark_account(
        &self,
        native: &Value,
        binding: &Value,
        request: &Value,
        window: &Value,
        record: &Value,
    ) -> Result<Account, String> {
        let candidate = binding["candidate_id"]
            .as_str()
            .ok_or("Missing benchmark account identity")?;
        let timing = &native["summary"]["display_timing"];
        if native["candidate_id"] != candidate
            || request["strategy"]["strategy_id"] != candidate
            || binding["request_hash"] != native["request_hash"]
            || binding["request_hash"] != request["request_hash"]
            || timing["request_hash"] != request["request_hash"]
            || request["workflow"]["window"] != *window
            || timing["history_start"] != window["history_start"]
            || timing["effective_score_start"] != window["start"]
            || timing["effective_score_end"] != window["end"]
            || native["execution_spec"] != request["simulation"]["perpetual_execution_spec"]
        {
            return Err("Benchmark account term or identity binding differs".into());
        }
        let reference = &native["artifacts"][VALUATIONS];
        if reference["row_count"]
            .as_u64()
            .is_none_or(|count| count > crate::perpetual_equity_report::MAX_VALUATIONS as u64)
        {
            return Err("Benchmark valuation count exceeds report budget".into());
        }
        let valuations = self.table_record(
            record,
            reference,
            candidate,
            &[
                "observation_time_ns",
                "session_label",
                "opening_equity_anchor",
                "equity_atoms",
            ],
        )?;
        serde_json::from_value(json!({"candidate_id":candidate,"request_hash":native["request_hash"],
            "result_hash":binding["result_hash"],"source_bundle_id":native["source_bundle_id"],
            "source_content_hash":native["source_content_hash"],"terms":comparison_terms(request),
            "window":{"requested":window,"formal":fields(timing,&["history_start","effective_score_start","effective_score_end"])},
            "performance":native["summary"]["performance"],"valuations":valuations})).map_err(error)
    }

    fn benchmark(&self) -> Result<Value, String> {
        let has_relation = self.records.iter().any(|record| {
            record["artifact_type"] == ACCOUNT_FILE && record["candidate_id"] == self.candidate
        });
        if !has_relation {
            return Ok(
                json!({"schema_version":"perpetual_benchmark_report.v1","run_id":self.run,
                "candidate_id":self.candidate,"available":false,"reason":"tradable_benchmark_not_requested",
                "display_points":[],"market_price_reference_is_tradable":false}),
            );
        }
        let record = self.record(ACCOUNT_FILE)?;
        let relation = read_json(&record_path(self.root, record, self.canceled)?)?;
        let primary = &relation["primary"];
        let hold = &relation["benchmark"];
        let window = &relation["window"];
        let result_record = self.record("perpetual_backtest_result.v1")?;
        if record["schema_version"] != "tradable_benchmark_relation.v1"
            || relation["status"] != "validated_account_saved"
            || relation["kind"] != "buy_and_hold"
            || primary["run_id"] != self.run
            || hold["run_id"] != self.run
            || primary["native_file_sha256"] != result_record["content_hash"]
        {
            return Err("Benchmark relation identity differs".into());
        }
        let collection = one(self.records, |record| {
            record["artifact_type"] == "engine_request_collection.v2"
        })?;
        let requests = read_json(&record_path(self.root, collection, self.canceled)?)?;
        let request = one(rows(&requests)?, |value| {
            value["strategy"]["strategy_id"] == self.candidate
                && value["request_hash"] == primary["request_hash"]
        })?;
        let baseline_path = &hold["native_result_path"];
        let baseline = read_json(&record_path(
            self.root,
            self.benchmark_file(baseline_path)?,
            self.canceled,
        )?)?;
        let bound = |name| {
            let path = Path::new(
                baseline_path
                    .as_str()
                    .ok_or("Missing benchmark result path")?,
            )
            .with_file_name(name);
            read_json(&record_path(
                self.root,
                self.benchmark_file(&json!(display(&path)))?,
                self.canceled,
            )?)
        };
        let baseline_request = bound("bound_benchmark_request.json")?;
        let validation = bound("mandatory_validation.json")?;
        let canonical = one(self.records, |record| {
            record["artifact_type"] == "canonical_result_bundle_json"
        })?;
        let canonical = read_json(&record_path(self.root, canonical, self.canceled)?)?;
        let primary_validation = &one(rows(&canonical["candidates"])?, |row| {
            row["strategy_id"] == self.candidate
        })?["run_validation"]["result_validation"];
        if validation["status"] != "valid"
            || validation["result_hash"] != hold["result_hash"]
            || primary_validation["status"] != "valid"
            || primary_validation["result_hash"] != primary["result_hash"]
            || comparison_terms(request) != relation["comparison_terms"]
        {
            return Err("Benchmark account validation differs".into());
        }
        for file in rows(&relation["files"])? {
            let evidence = self.benchmark_file(&file["path"])?;
            if evidence["content_hash"] != file["sha256"] {
                return Err("Benchmark account file digest differs".into());
            }
            record_path(self.root, evidence, self.canceled)?;
        }
        for (role, reference) in self.result["artifacts"]
            .as_object()
            .ok_or("Missing primary ledgers")?
        {
            let kind = format!("perpetual_{}.v1", role.trim_start_matches("perpetual_"));
            let evidence = self.record(&kind)?;
            if evidence["content_hash"] != reference["sha256"] {
                return Err("Primary ledger digest differs".into());
            }
            record_path(self.root, evidence, self.canceled)?;
        }
        let journal = self.record("perpetual_account_journal.v1")?;
        if journal["content_hash"] != self.result["journal_sha256"] {
            return Err("Primary journal digest differs".into());
        }
        record_path(self.root, journal, self.canceled)?;
        let record_hold = self.benchmark_file(&baseline["artifacts"][VALUATIONS]["path"])?;
        let pair = PairInput {
            run_id: self.run.to_owned(),
            relation_hash: record["content_hash"]
                .as_str()
                .ok_or("Missing benchmark relation digest")?
                .to_owned(),
            primary: self.benchmark_account(
                &self.result,
                primary,
                request,
                window,
                self.record("perpetual_valuation_series.v1")?,
            )?,
            benchmark: self.benchmark_account(
                &baseline,
                hold,
                &baseline_request,
                window,
                record_hold,
            )?,
            source_contract: serde_json::from_value(relation["source_contract"].clone())
                .map_err(error)?,
        };
        let account = &self.result["execution_spec"]["account"];
        let contract = json!({"currency":account["identity"]["base_currency"],"money_scale":account["scales"]["money_scale"],
            "window":pair.primary.window,"valuation_alignment":"complete_one_for_one_no_interpolation",
            "validation":"mandatory_native_reports_and_committed_file_sha_rechecked",
            "benchmark_metrics_source":"validated_native_benchmark_summary.performance",
            "sample_basis":"all_native_valuation_rows_including_opening_anchor","source_contract":relation["source_contract"],
            "benchmark_holdings":relation["declaration"]["weights"],"execution_policy":relation["declaration"]["execution_policy"]});
        let mut report = perpetual_benchmark_report::project(pair)?;
        report["pair_contract"] = contract;
        if crate::engine_service::serialized_json_size(&report).map_err(error)? > 512 * 1024 {
            return Err("Benchmark report response budget exceeded".into());
        }
        Ok(report)
    }

    fn identity(&self, hash: &Value) -> Value {
        let account = &self.result["execution_spec"]["account"];
        json!({"run_id":self.run,"candidate_id":self.candidate,"source_hash":hash,
            "currency":account["identity"]["base_currency"],"money_scale":account["scales"]["money_scale"]})
    }

    fn equity(&self) -> Result<Value, String> {
        let reference = &self.result["artifacts"][VALUATIONS];
        let count = reference["row_count"].as_u64().unwrap_or(0);
        let reason = if self.result["result_materialization"] == "summary_only" {
            Some("summary_only_replay_required")
        } else if reference.is_null() {
            Some("not_generated")
        } else if count > crate::perpetual_equity_report::MAX_VALUATIONS as u64 {
            Some("valuation_budget_exceeded")
        } else {
            None
        };
        let mut input = self.identity(&reference["sha256"]);
        if let Some(reason) = reason {
            input.as_object_mut().unwrap().extend(json!({"schema_version":"perpetual_equity_report.v1","scope":"candidate",
                "available":false,"reason":reason,"capability_status":"unavailable","valuation_row_count":count,
                "definitions":{},"statistics":null,"months":[],"years":[],"maximum_drawdown_segment":null,
                "recovery_segments":[],"recovery_segments_omitted_count":0,"display_points":[]}).as_object().unwrap().clone());
            return Ok(input);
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
        let timing = &self.result["summary"]["display_timing"];
        if timing["effective_score_start"].is_string() && timing["effective_score_end"].is_string()
        {
            let start = valuations.first().ok_or("Missing opening valuation")?;
            let end = valuations.last().ok_or("Missing terminal valuation")?;
            input["score_window"] = json!({"start_time_ns":start["observation_time_ns"],"end_time_ns":end["observation_time_ns"]});
        }
        let cycles = &self.result["artifacts"][CYCLES];
        input["position_intervals"] = if cycles["row_count"]
            .as_u64()
            .is_some_and(|count| count > crate::perpetual_trade_report::MAX_REPORT_CYCLES as u64)
        {
            json!({"unavailable_reason":"cycle_budget_exceeded"})
        } else if !cycles.is_null() && self.result["summary"]["trade_summary"]["available"] == true
        {
            let intervals = self.table(
                CYCLES,
                &[
                    "instrument",
                    "cycle_id",
                    "entry_time_ns",
                    "exit_time_ns",
                    "completed",
                ],
            )?;
            json!({"source_hash":cycles["sha256"],"intervals":intervals})
        } else {
            json!({"unavailable_reason":"complete_verified_position_intervals_not_generated"})
        };
        input["valuations"] = json!(valuations);
        let report = crate::perpetual_equity_report::project_perpetual_equity_report(
            serde_json::from_value(input).map_err(error)?,
        )?;
        serde_json::to_value(report).map_err(error)
    }

    fn trade(&self) -> Result<Value, String> {
        let reference = &self.result["artifacts"][CYCLES];
        let trade = &self.result["summary"]["trade_summary"];
        let reason = if self.result["result_materialization"] == "summary_only" {
            Some("summary_only_replay_required")
        } else if trade["available"] != true {
            Some("original_account_receipt_projection_unavailable")
        } else if reference["row_count"]
            .as_u64()
            .is_some_and(|count| count > crate::perpetual_trade_report::MAX_REPORT_CYCLES as u64)
        {
            Some("cycle_budget_exceeded")
        } else {
            None
        };
        let mut input = self.identity(&reference["sha256"]);
        if let Some(reason) = reason {
            input.as_object_mut().unwrap().extend(json!({"schema_version":"perpetual_trade_report.v1","scope":"candidate",
                "available":false,"reason":reason,"capability_status":"unavailable","statistics":null,"histogram_basis":"net_realized_currency_amount",
                "histogram":[],"positive_top_20_percent":null,"concentration_reason":null,"cycle_row_count":null,
                "positive_lorenz":null,"positive_gini":null,"positive_lorenz_reason":reason}).as_object().unwrap().clone());
            return Ok(input);
        }
        let cycles = self.table(
            CYCLES,
            &[
                "cycle_id",
                "side",
                "completed",
                "opened_quantity_atoms",
                "closed_quantity_atoms",
                "net_realized_atoms",
                "exit_time_ns",
            ],
        )?;
        input["expected_summary"] = fields(
            trade,
            &[
                "completed_count",
                "winning_count",
                "completed_net_realized_atoms",
            ],
        );
        input["cycles"] = json!(cycles
            .iter()
            .map(|row| fields(row, &["completed", "net_realized_atoms"]))
            .collect::<Vec<_>>());
        input["percentage_evidence"] = self
            .percentage_evidence(cycles)
            .unwrap_or_else(|_| json!({"unavailable_reason":"opening_evidence_unavailable"}));
        let report = crate::perpetual_trade_report::project_perpetual_trade_report(
            serde_json::from_value(input).map_err(error)?,
        )?;
        serde_json::to_value(report).map_err(error)
    }

    fn percentage_evidence(&self, cycles: Vec<Value>) -> Result<Value, String> {
        let unavailable = || json!({"unavailable_reason":"percentage_input_budget_exceeded"});
        let fill = &self.result["artifacts"][FILLS];
        let fill_record = self.record("perpetual_fills.v1")?;
        if fill["row_count"].as_u64().is_some_and(|n| n > 80_000)
            || fill_record["size_bytes"]
                .as_u64()
                .is_some_and(|n| n > 32 * 1024 * 1024)
        {
            return Ok(unavailable());
        }
        let journal = self.record("perpetual_account_journal.v1")?;
        let path = record_path(self.root, journal, self.canceled)?;
        if self.result["journal_sha256"] != journal["content_hash"]
            || snapshot_relative(self.result["journal_path"].as_str().unwrap_or_default(), self.run)
                .is_none_or(|relative| relative != journal["relative_path"])
        {
            return Err("Report journal identity differs".into());
        }
        // Keep Windows' extended path prefix while escaping SQLite URI delimiters.
        let path = path
            .to_str()
            .ok_or("Invalid report journal path")?
            .replace('%', "%25")
            .replace('?', "%3F")
            .replace('#', "%23");
        let uri = format!("file:{path}?mode=ro&immutable=1");
        let db = rusqlite::Connection::open_with_flags(
            uri,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_URI,
        )
        .map_err(error)?;
        let (schema, context, count, digest, bytes): (String, Vec<u8>, i64, String, i64) = db.query_row(
            "SELECT schema,context,count,digest,payload_bytes FROM execution_journal_meta WHERE singleton=1", [],
            |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?,row.get(4)?))).map_err(error)?;
        let receipt = &self.result["receipt"]["account_receipt"];
        if schema != "execution_journal.v1"
            || receipt["journal_head"]
                != json!({"count":count,"digest":digest,"payload_bytes":bytes})
            || receipt["execution_context_sha256"] != format!("{:x}", Sha256::digest(&context))
        {
            return Err("Report journal head differs".into());
        }
        if count > 100_000 || bytes > 256 * 1024 * 1024 {
            return Ok(unavailable());
        }
        let mut statement = db
            .prepare("SELECT cursor,record FROM execution_journal_rows ORDER BY cursor")
            .map_err(error)?;
        let mut journal_rows = statement.query([]).map_err(error)?;
        let mut raw = BTreeMap::new();
        let mut cursor = 0i64;
        while let Some(row) = journal_rows.next().map_err(error)? {
            cursor += 1;
            if (self.canceled)() || cursor != row.get::<_, i64>(0).map_err(error)? {
                return Err("Invalid report journal cursor".into());
            }
            let record: Value =
                serde_json::from_slice(&row.get::<_, Vec<u8>>(1).map_err(error)?).map_err(error)?;
            for fill in record["outcome"]["Activation"]["fills"]
                .as_array()
                .into_iter()
                .flatten()
            {
                let id = fill["account_receipt"]["event_id"]
                    .as_str()
                    .ok_or("Missing fill identity")?;
                let mut retained = fields(fill, &["order_id", "price", "quantity"]);
                retained["receipt"] = fields(
                    &fill["account_receipt"],
                    &["event_id", "opened_quantity", "closed_quantity"],
                );
                if raw.insert(id.to_owned(), retained).is_some() || raw.len() > 80_000 {
                    return Err("Invalid journal fill population".into());
                }
            }
        }
        if cursor != count {
            return Err("Report journal row count differs".into());
        }
        let mut fills = self.table(
            FILLS,
            &[
                "fill_id",
                "quantity_atoms",
                "price_atoms",
                "side",
                "open_cycle_id",
                "close_cycle_id",
                "order_id",
            ],
        )?;
        for fill in &mut fills {
            let raw = raw
                .remove(
                    fill["fill_id"]
                        .as_str()
                        .ok_or("Missing display fill identity")?,
                )
                .ok_or("Missing journal fill")?;
            if fill["order_id"] != raw["order_id"]
                || fill["price_atoms"].as_str() != Some(raw["price"].to_string().as_str())
                || fill["quantity_atoms"].as_str() != Some(raw["quantity"].to_string().as_str())
            {
                return Err("Journal fill differs from display fill".into());
            }
            fill.as_object_mut().unwrap().remove("order_id");
            fill["receipt"] = raw["receipt"].clone();
        }
        if !raw.is_empty() {
            return Err("Report fill coverage differs".into());
        }
        let evidence = json!({"source_hashes":{"cycles":self.result["artifacts"][CYCLES]["sha256"],"fills":fill["sha256"],"journal":journal["content_hash"]},
            "scales":self.result["execution_spec"]["account"]["scales"],"cycles":cycles,"fill_row_count":fills.len(),"fills":fills});
        if crate::engine_service::serialized_json_size(&evidence).map_err(error)? > 32 * 1024 * 1024
        {
            return Ok(unavailable());
        }
        Ok(evidence)
    }
}

pub(crate) fn run(input: Value, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
    let root = PathBuf::from(input["app_root"].as_str().ok_or("Missing report root")?)
        .canonicalize()
        .map_err(error)?;
    let run = input["run_id"]
        .as_str()
        .filter(|run| super::backtest::publication::valid_run_id(run))
        .ok_or("Invalid report run ID")?;
    let candidate = input["candidate_id"]
        .as_str()
        .ok_or("Missing report candidate identity")?;
    crate::candidate_identity::parse_candidate_id(candidate)?;
    let path = fenced(&root, Path::new(&format!("result_packages/{run}.json")))?;
    let package = load_package(&path, run)?;
    let registry = fenced(&root, Path::new(&format!("run_registry/{run}.json")))?;
    let entry = read_json(&registry)?;
    let commit = measure(&registry, canceled)?.1;
    if entry["status"] != "completed"
        || entry["run_id"] != run
        || entry["execution_backend"] != "rust_perpetual_account"
        || package["registry_commit_hash"] != commit
    {
        return Err("Report requires a committed native perpetual run".into());
    }
    let owner = one(rows(&package["candidates"])?, |row| {
        row["candidate_id"] == candidate
    })?;
    let mut source = Source {
        root: &root,
        run,
        candidate,
        records: rows(&package["artifacts"])?,
        refs: rows(&owner["artifact_refs"])?,
        result: Value::Null,
        canceled,
    };
    let result = read_json(&record_path(
        &root,
        source.record("perpetual_backtest_result.v1")?,
        canceled,
    )?)?;
    if result["candidate_id"] != candidate
        || result["schema_version"] != "perpetual_backtest_result.v1"
    {
        return Err("Report candidate identity differs".into());
    }
    source.result = result;
    let report = match input["view"].as_str() {
        Some("perpetual-trade-report") => source.trade()?,
        Some("perpetual-equity-report") => source.equity()?,
        Some("perpetual-benchmark-report") => source.benchmark()?,
        Some(view @ ("perpetual-price-chart" | "market-price-reference")) => {
            source.market(&entry, view)?
        }
        _ => return Err("Unsupported perpetual report view".into()),
    };
    if load_package(&path, run)? != package || measure(&registry, canceled)?.1 != commit {
        return Err("Run changed while reading report".into());
    }
    Ok(report)
}
