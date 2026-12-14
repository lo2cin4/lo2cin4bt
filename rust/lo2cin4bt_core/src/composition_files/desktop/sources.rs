use super::selection::SourceError;
use super::*;
use crate::composition_files::CashSourceMetadata;
use std::cell::RefCell;

const LEDGER: [&str; 5] = [
    "execution_equity_curve",
    "asset_trade_ledger",
    "asset_fill_ledger",
    "asset_ledger_summary",
    "asset_pnl_ledger",
];

struct Package<'a> {
    root: &'a Path,
    run: &'a str,
    body: Value,
    // Control documents and candidate indexes may influence admission without
    // being among the tables handed to the execution reader.
    files: RefCell<BTreeMap<String, String>>,
}

impl Package<'_> {
    fn path_ref(&self, path: &Path, rows: Option<usize>) -> Result<FileRef, String> {
        let relative = crate::saved_result_path::snapshot_relative(
            path.to_str().ok_or("Non-UTF-8 source path")?,
            self.run,
        )
        .ok_or("Source path escaped the managed run")?;
        let record = unique(records(&self.body).filter(|r| r["relative_path"] == relative))?;
        let proof = reference(self.root, self.run, record, rows)?;
        self.track(&proof);
        Ok(proof)
    }

    fn track(&self, proof: &FileRef) {
        self.files
            .borrow_mut()
            .insert(proof.relative_path.clone(), proof.content_hash.clone());
    }

    fn control(&self, record: &Value, canceled: &dyn Fn() -> bool) -> Result<Value, String> {
        let reference = reference(self.root, self.run, record, None)?;
        let body = io::read_control_collection(self.root, &reference, canceled)?;
        self.track(&reference);
        if body.is_object()
            && body["schema_version"] != record["schema_version"]
            && !(record["artifact_type"] == "cash_valuation_series_manifest.v1"
                && body["schema_version"] == "cash_valuation_series.v1")
        {
            return Err("Source control schema differs".into());
        }
        Ok(body)
    }
}

pub(super) fn describe(
    root: &Path,
    expected: &SourceIdentity,
    weight: u32,
    canceled: &dyn Fn() -> bool,
) -> Result<SavedSource, String> {
    let (source, _) = resolve(
        root,
        &expected.run_id,
        &expected.candidate_id,
        weight,
        canceled,
    )
    .map_err(|err| err.message)?;
    if &source.identity != expected {
        return Err("Selected result, parameters or market data version changed".into());
    }
    Ok(source)
}

pub(super) fn resolve(
    root: &Path,
    run: &str,
    candidate_id: &str,
    weight: u32,
    canceled: &dyn Fn() -> bool,
) -> Result<(SavedSource, BTreeMap<String, String>), SourceError> {
    let (body, commit) = open_package(root, run)?;
    let package = Package {
        root,
        run,
        body,
        files: RefCell::default(),
    };
    package.track(&commit);
    if let Some(expected) = package.body.get("registry_commit_hash") {
        let (row, proof) = read_meta(root, &format!("run_registry/{run}.json"), PACKAGE_LIMIT)?;
        if expected != &proof.content_hash || row["run_id"] != run || row["status"] != "completed" {
            return Err("Committed source registry differs".into());
        }
        package.track(&proof);
    }
    if !matches!(
        package.body["workflow"].as_str(),
        Some("single_backtest" | "parameter_matrix")
    ) {
        return Err(SourceError::identity(
            "Unsupported composition source workflow",
        ));
    }
    unique(
        package.body["candidates"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|r| r["candidate_id"] == candidate_id),
    )
    .map_err(|_| SourceError::identity("Missing or ambiguous committed candidate"))?;
    let mut canonicals = Vec::new();
    let mut markets = Vec::new();
    for record in records(&package.body) {
        match record["schema_version"].as_str() {
            Some("canonical_result_bundle.v1") => {
                let control = package.control(record, canceled)?;
                if control["candidates"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|c| {
                        c["strategy_id"] == candidate_id
                            && (c["config"].is_object()
                                || control["artifact_type"] == "perpetual_backtest_bundle")
                    })
                {
                    canonicals.push((record, control));
                }
            }
            Some("market_data_bundle.v3") => {
                let control = package.control(record, canceled)?;
                if control["seal"]["state"] == "sealed" && control["tables"].is_object() {
                    markets.push((record, control));
                }
            }
            _ => {}
        }
    }
    let [(canonical_record, canonical)] = &canonicals[..] else {
        return Err("Canonical source is ambiguous".into());
    };
    let [(market_record, manifest)] = &markets[..] else {
        return Err("Sealed market source is ambiguous".into());
    };
    let perpetual = canonical["artifact_type"] == "perpetual_backtest_bundle";
    let candidate = unique(
        canonical["candidates"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["strategy_id"] == candidate_id),
    )?;
    let cash =
        canonical["artifact_type"] == "cash_spot_bundle" && candidate["result_type"] == "cash_spot";
    let validation = &candidate["run_validation"];
    let report = &validation["result_validation"];
    let valid = if cash {
        &canonical["validation"]["status"]
    } else {
        &validation["status"]
    };
    if canonical.get("run_id").is_some_and(|id| id != run) {
        return Err(SourceError::identity(
            "Canonical source run identity differs",
        ));
    }
    if valid != "valid"
        || canonical
            .get("validation")
            .is_some_and(|v| v["status"] != "valid")
        || report["status"] != "valid"
        || report
            .get("errors")
            .is_some_and(|v| v.as_array().is_none_or(|errors| !errors.is_empty()))
        || canonical.get("result_hashes").is_some_and(|v| {
            v.as_array()
                .is_none_or(|hashes| !hashes.contains(&report["result_hash"]))
        })
    {
        return Err(SourceError::validation(
            "Candidate is missing canonical validation",
        ));
    }
    let mut perp = None;
    let config = if perpetual {
        let record = candidate_role(&package.body, candidate_id, "perpetual_backtest_result.v1")?;
        let result = package.control(record, canceled)?;
        let (request_record, request) =
            request(&package, candidate_id, &result["request_hash"], canceled)?;
        perp = Some((record, result, request_record));
        request
    } else {
        candidate["config"].clone()
    };
    let parameter_hash = hash(&python_bytes(&config)?);
    let data_version = format!(
        "mdbv3-sha256-{}",
        plain_hash(&manifest["seal"]["content_hash"])?
    );
    if manifest["bundle_id"] != data_version {
        return Err("Selected market data version changed".into());
    }
    let account = &config["simulation"]["account"];
    let currency = string(&account["base_currency"])?;
    let mode = account["balance_mode"].as_str();
    let account_type = account["account_type"].as_str();
    let account_valid = if perpetual {
        mode == Some("cash") && account_type == Some("usdt_perpetual")
    } else {
        mode == Some("normalized_equity")
            || (cash && mode == Some("cash") && matches!(account_type, Some("cash" | "margin")))
    };
    if !account_valid || currency.trim().is_empty() {
        return Err("Unsupported source account".into());
    }
    let stream = &manifest["execution_stream"];
    let spec = &stream["bar_spec"];
    let semantics = &stream["timestamp_semantics"];
    let unit = string(&spec["unit"])?;
    let seconds = match unit {
        "second" => 1,
        "minute" => 60,
        "hour" => 3600,
        "day" => 86400,
        _ => return Err("Unsupported source bar unit".into()),
    };
    let step: u32 = decode(&spec["step"])?;
    let period_seconds = step
        .checked_mul(seconds)
        .filter(|v| (1..=86400).contains(v))
        .ok_or("Invalid source period")?;
    if spec["aggregation"] != "time"
        || semantics["timestamp_convention"] != "bar_close"
        || semantics["availability_policy"] != "bar_close"
        || semantics["interval_boundary"] != "left_open_right_closed"
        || (cash && unit != "day")
    {
        return Err("Unsupported source clock".into());
    }
    let calendar = string(&stream["calendar_id"])?;
    if calendar.trim().is_empty() {
        return Err("Missing source calendar".into());
    }
    let mut out = SavedSource {
        identity: SourceIdentity {
            run_id: run.into(),
            candidate_id: candidate_id.into(),
            result_hash: plain_hash(&report["result_hash"])
                .map_err(SourceError::validation)?
                .into(),
            parameter_hash: parameter_hash[7..].to_owned(),
            data_version: data_version.clone(),
        },
        weight_bps: weight,
        valuation_currency: currency.into(),
        period_seconds,
        daily: unit == "day",
        calendar_id: calendar.into(),
        execution_stream_id: string(&stream["stream_id"])?.into(),
        symbols: decode(&stream["symbols"])?,
        tables: BTreeMap::new(),
        cash: None,
        perpetual: None,
    };
    let market_dir = Path::new(string(&market_record["relative_path"])?)
        .parent()
        .ok_or("Invalid market manifest path")?;
    for (role, declared) in [
        (
            "execution_rows",
            &manifest["tables"][string(&stream["table"])?],
        ),
        (
            "session_windows",
            &manifest["tables"]["session_windows"][string(&stream["session_window_table"])?],
        ),
    ] {
        out.tables.insert(
            role.into(),
            package.path_ref(
                &market_dir.join(string(&declared["path"])?),
                Some(decode(&declared["row_count"])?),
            )?,
        );
    }
    if cash {
        if records(&package.body)
            .filter(|r| r["schema_version"] == "canonical_result_bundle.v1")
            .count()
            != 1
        {
            return Err("Cash canonical bundle is ambiguous".into());
        }
        out.tables.insert(
            "canonical".into(),
            reference(root, run, canonical_record, Some(1))?,
        );
        cash_tables(&package, candidate, report, canonical, &mut out, canceled)?;
    } else if let Some((record, result, request_record)) = perp {
        for (role, record) in [
            ("canonical", *canonical_record),
            ("market_manifest", *market_record),
            ("perpetual_result", record),
            ("perpetual_request", request_record),
        ] {
            out.tables
                .insert(role.into(), reference(root, run, record, None)?);
        }
        for role in [
            "execution_equity_curve",
            "perpetual_account_history",
            "perpetual_fills",
            "perpetual_orders",
            "perpetual_trade_cycles",
            "perpetual_valuation_series",
        ] {
            let item = &result["artifacts"][role];
            let evidence = SourceError::role(role);
            let count = decode(&item["row_count"]).map_err(evidence)?;
            let committed = candidate_role(&package.body, candidate_id, role).ok();
            let table = package
                .path_ref(
                    Path::new(string(&item["path"]).map_err(evidence)?),
                    Some(count),
                )
                .map_err(evidence)?;
            let in_refs = package.body["candidates"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|r| r["candidate_id"] == candidate_id)
                .and_then(|r| r["artifact_refs"].as_array())
                .is_some_and(|refs| refs.contains(&json!(table.relative_path)));
            if !in_refs
                || committed.is_some_and(|r| r["relative_path"] != table.relative_path)
                || item["row_count"] != report["table_row_counts"][role]
                || item["sha256"] != table.content_hash
            {
                return Err("Perpetual source role is inconsistent".into());
            }
            out.tables.insert(role.into(), table);
        }
        let checks: BTreeSet<_> = report["checks"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|r| r["status"] == "passed")
            .filter_map(|r| r["check_id"].as_str())
            .collect();
        if ![
            "independent_account_journal_replay",
            "exact_source_derived_table_values",
            "complete_sealed_source_coverage",
        ]
        .iter()
        .all(|c| checks.contains(c))
            || result["status"] != "complete"
            || result["validator"] != "sealed_perpetual_source_journal_and_tables.v1"
            || result["request_id"] != candidate_id
            || result["candidate_id"] != candidate_id
            || result["source_bundle_id"] != data_version
            || format!("mdbv3-sha256-{}", string(&result["source_content_hash"])?) != data_version
            || result["execution_spec"]["account"]["identity"]["candidate_id"] != candidate_id
            || result["execution_spec"]["account"]["identity"]["base_currency"] != currency
            || result["execution_spec"]["account"]["initial_wallet"]
                != account["starting_balance_atoms"]
        {
            return Err(SourceError::validation(
                "Perpetual source validation is missing",
            ));
        }
        out.perpetual = Some(crate::composition_files::PerpetualSourceMetadata {
            request_hash: string(&result["request_hash"])?.into(),
            source_content_hash: string(&result["source_content_hash"])?.into(),
        });
    } else {
        let bundle = &validation["rust_artifact_bundle"];
        let index = if bundle["candidate_index_path"].is_null() {
            None
        } else {
            Some(indexed_tables(&package, bundle, candidate_id, canceled)?)
        };
        for role in LEDGER {
            let paths = &canonical["bundle_paths"];
            let has_role = index
                .as_ref()
                .map_or_else(|| !paths[role].is_null(), |rows| rows.contains_key(role));
            let stored_role = if role == "execution_equity_curve" && !has_role && out.daily {
                "equity_curve"
            } else {
                role
            };
            let evidence = SourceError::role(role);
            let validated_count =
                decode(&report["table_row_counts"][stored_role]).map_err(evidence)?;
            let path = if let Some(index) = &index {
                let (path, count) = index
                    .get(stored_role)
                    .ok_or_else(|| evidence("Selected index is missing the source role".into()))?;
                if *count != validated_count {
                    return Err("Source index and validated row counts disagree".into());
                }
                path.as_str()
            } else {
                string(&paths[stored_role]).map_err(evidence)?
            };
            out.tables.insert(
                role.into(),
                package
                    .path_ref(Path::new(path), Some(validated_count))
                    .map_err(evidence)?,
            );
        }
        let schema = parquet_meta(root, &out.tables["execution_equity_curve"])?;
        let mut required = vec![
            "Observation_basis".to_owned(),
            "Actual_cash_weight".to_owned(),
        ];
        required.extend(out.symbols.iter().map(|s| format!("Actual_weight_{s}")));
        if required
            .iter()
            .any(|name| schema.schema().index_of(name).is_err())
        {
            return Err(SourceError::holdings(
                "Saved NAV lacks actual holdings evidence",
            ));
        }
    }
    for proof in out.tables.values() {
        package.track(proof);
    }
    Ok((out, package.files.into_inner()))
}

fn indexed_tables(
    package: &Package<'_>,
    bundle: &Value,
    candidate: &str,
    canceled: &dyn Fn() -> bool,
) -> Result<BTreeMap<String, (String, usize)>, String> {
    let proof = package.path_ref(Path::new(string(&bundle["candidate_index_path"])?), None)?;
    if proof.size_bytes > 4 * 1024 * 1024
        || proof.row_count > 50_000
        || proof.content_hash != bundle["candidate_index_content_hash"]
        || bundle["candidate_index_schema"] != "candidate_detail_index.v1"
    {
        return Err("Candidate index seal or budget differs".into());
    }
    let builder = parquet_meta(package.root, &proof)?;
    if builder
        .metadata()
        .row_groups()
        .iter()
        .map(|g| g.total_byte_size())
        .sum::<i64>()
        > 32 * 1024 * 1024
    {
        return Err("Candidate index exceeds decoded budget".into());
    }
    let rows = io::read(
        package.root,
        &proof,
        None,
        &mut io::ReadBudget::default(),
        canceled,
    )?;
    let mut candidates = BTreeSet::new();
    let mut tables = BTreeMap::new();
    for row in &rows {
        let row_id = io::text(row, "candidate_id")?;
        candidates.insert(row_id);
        if row.get("schema_version") != Some(&bundle["candidate_index_schema"])
            || row.get("candidate_count") != Some(&bundle["candidate_count"])
            || row.get("storage_run_id") != Some(&bundle["run_id"])
        {
            return Err("Candidate index identity differs".into());
        }
        if row_id == candidate {
            if row.get("record_kind").and_then(Value::as_str) == Some("verified_summary") {
                return Err("Source detail is unmaterialized".into());
            }
            let role = io::text(row, "table_name")?;
            let path = io::text(row, "path")?;
            let count = decode(
                row.get("row_count")
                    .ok_or("Candidate index row count missing")?,
            )?;
            if tables.insert(role.into(), (path.into(), count)).is_some() {
                return Err("Duplicate selected candidate index role".into());
            }
        }
    }
    if json!(candidates.len()) != bundle["candidate_count"] {
        return Err("Candidate index population differs".into());
    }
    Ok(tables)
}

fn request<'a>(
    package: &'a Package<'_>,
    id: &str,
    request_hash: &Value,
    canceled: &dyn Fn() -> bool,
) -> Result<(&'a Value, Value), String> {
    let record = unique(
        records(&package.body).filter(|r| r["artifact_type"] == "engine_request_collection.v2"),
    )?;
    let collection = package.control(record, canceled)?;
    let rows = collection
        .as_array()
        .ok_or("Missing committed request collection")?;
    if json!(rows.len()) != record["row_count"] {
        return Err("Invalid committed request count".into());
    }
    let request = unique(
        rows.iter()
            .filter(|r| r["request_id"] == id && &r["request_hash"] == request_hash),
    )?
    .clone();
    let validated: crate::engine_request::EngineRequestV2 = decode(&request)?;
    validated.validate().map_err(error)?;
    Ok((record, request))
}

fn cash_tables(
    package: &Package<'_>,
    candidate: &Value,
    report: &Value,
    canonical: &Value,
    out: &mut SavedSource,
    canceled: &dyn Fn() -> bool,
) -> Result<(), SourceError> {
    let id = out.identity.candidate_id.as_str();
    let mut controls = BTreeMap::new();
    for (role, kind) in [
        ("cash_financial_events", "cash_financial_events.v1"),
        ("cash_fill_lineage", "cash_fill_lineage.v1"),
        ("cash_execution_projection", "cash_execution_projection.v1"),
        (
            "cash_execution_manifest",
            "cash_execution_projection_manifest.v1",
        ),
        ("cash_valuation_series", "cash_valuation_series.v1"),
        (
            "cash_valuation_manifest",
            "cash_valuation_series_manifest.v1",
        ),
        ("cash_valuation_result", "cash_valuation_result.v1"),
    ] {
        let evidence = SourceError::role(role);
        let record = candidate_role(&package.body, id, kind).map_err(evidence)?;
        out.tables.insert(
            role.into(),
            reference(package.root, package.run, record, None).map_err(evidence)?,
        );
        if matches!(
            role,
            "cash_execution_manifest" | "cash_valuation_result" | "cash_valuation_manifest"
        ) {
            controls.insert(role, package.control(record, canceled)?);
        }
    }
    let mut performances = Vec::new();
    for record in records(&package.body).filter(|r| r["schema_version"] == "cash_performance.v1") {
        let control = package.control(record, canceled)?;
        if control["candidate_id"] == id {
            performances.push((record, control));
        }
    }
    let [(performance_record, performance)] = &performances[..] else {
        return Err("Missing unique cash performance".into());
    };
    out.tables.insert(
        "cash_performance".into(),
        reference(package.root, package.run, performance_record, None)?,
    );
    out.tables.insert(
        "cash_equity_curve".into(),
        package
            .path_ref(
                Path::new(
                    string(&candidate["table_paths"]["equity_curve"])
                        .map_err(SourceError::holdings)?,
                ),
                None,
            )
            .map_err(SourceError::holdings)?,
    );
    let request_id = string(&candidate["request_id"])?;
    let request_hash = plain_hash(&candidate["request_hash"])?;
    let source_hash = plain_hash(&candidate["source_content_hash"])?;
    let valuation = &controls["cash_valuation_result"];
    let manifest = &controls["cash_valuation_manifest"];
    let projection = &controls["cash_execution_manifest"];
    let summary = &projection["trade_summary"];
    let file_hash = |role: &str| out.tables[role].content_hash.strip_prefix("sha256:");
    if request_id.is_empty()
        || candidate["source_bundle_id"] != out.identity.data_version
        || format!("mdbv3-sha256-{source_hash}") != out.identity.data_version
        || !canonical["result_hashes"]
            .as_array()
            .is_some_and(|hashes| hashes.contains(&report["result_hash"]))
        || [performance, valuation, manifest].iter().any(|body| {
            body["candidate_id"] != id
                || body["request_hash"] != request_hash
                || body["source_content_hash"] != source_hash
                || body["source_bundle_id"] != out.identity.data_version
        })
        || projection["candidate_id"] != id
        || projection["input_key"] != source_hash
        || projection["artifact_file_sha256"].as_str() != file_hash("cash_execution_projection")
        || projection["financial_artifact_sha256"].as_str() != file_hash("cash_financial_events")
        || projection["row_count"] != out.tables["cash_execution_projection"].row_count
        || summary["available"] != true
        || summary["net_source"]
            != "original_cash_reducer_realized_delta_including_allocated_entry_and_exit_fees.v1"
        || valuation["nav_status"] != "available"
        || valuation["series_complete"] != true
        || manifest["series_complete"] != true
        || manifest["request_id"] != request_id
        || manifest["artifact_file_sha256"].as_str() != file_hash("cash_valuation_series")
        || manifest["row_count"] != out.tables["cash_valuation_series"].row_count
        || performance["result_hash"] != out.identity.result_hash
        || performance["currency"] != out.valuation_currency
        || performance["dividend_withholding_tax"] != "not_modeled"
    {
        return Err("Native cash report or evidence binding differs".into());
    }
    let money_scale: u32 = decode(&performance["money_scale"])?;
    let opening = string(&performance["opening_cash_atoms"])?;
    let final_nav = string(&valuation["final_nav_atoms"])?;
    if money_scale > 9
        || !opening.bytes().all(|b| b.is_ascii_digit())
        || !final_nav.bytes().all(|b| b.is_ascii_digit())
        || opening.parse::<i64>().map_err(error)? <= 0
        || final_nav.is_empty()
    {
        return Err("Native cash scale or balance unavailable".into());
    }
    let mut single_spec = None;
    if out.symbols.len() == 1
        && parquet_meta(package.root, &out.tables["cash_valuation_series"])?
            .schema()
            .index_of("positions_json")
            .is_err()
    {
        let (record, request) = request(package, request_id, &candidate["request_hash"], canceled)?;
        let cap = &request["simulation"]["cash_quantity_capability"];
        if cap["model"] != "cash_spot_quantity"
            || cap["position_scope"] != "long_only_netting"
            || cap["money_scale"] != money_scale
        {
            return Err("Unsupported single-asset cash contract".into());
        }
        let fields = [
            "money_scale",
            "price_scale",
            "quantity_scale",
            "money_increment",
            "price_increment",
            "quantity_increment",
        ];
        let projection: serde_json::Map<_, _> = fields
            .into_iter()
            .map(|key| (key.to_owned(), cap[key].clone()))
            .collect();
        single_spec = Some(decode(&Value::Object(projection))?);
        out.tables.insert(
            "cash_single_request".into(),
            reference(package.root, package.run, record, None)?,
        );
    }
    out.cash = Some(CashSourceMetadata {
        request_id: request_id.into(),
        request_hash: request_hash.into(),
        source_content_hash: source_hash.into(),
        money_scale,
        opening_cash_atoms: opening.into(),
        final_nav_atoms: final_nav.into(),
        tax_policy: "not_modeled".into(),
        trade_summary: summary.clone(),
        single_spec,
    });
    Ok(())
}
