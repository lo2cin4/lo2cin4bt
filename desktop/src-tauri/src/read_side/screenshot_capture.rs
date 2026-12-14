use std::path::Path;

use hyper::{Method, StatusCode, Uri};
use serde_json::{json, Value};

use super::result_reads::{candidate_id, Source};
use super::{backtests, metrics, parameter_matrix, series};
use super::{native_response, query_params, valid_run_id, APP};
use crate::gateway::GatewayResponse;

const PERPETUAL: &str = "perpetual_backtest_result.v1";
const DETAIL: &[&str] = &["backtest_detail_bundle_json", "backtest_detail_index"];

pub(crate) struct Selection {
    pub(crate) candidate: String,
    pub(crate) result_type: String,
    pub(crate) materialization: String,
}

pub(crate) fn screenshot_selection(repo: &Path, run: &str, requested: &str) -> Option<Selection> {
    let root = repo.canonicalize().ok()?.join("outputs/app");
    let mut source = Source::open_capture(&root, run)?;
    let candidate = if let Some(candidate) = candidate_id(requested).filter(|id| id == requested) {
        source.has_candidate(&candidate).then_some(candidate)?
    } else {
        source
            .sole_candidate()
            .filter(|_| legacy_alias(&mut source, requested))?
    };
    let (result_type, materialization) = if let Some(perpetual) =
        perpetual(&mut source, &candidate)?
    {
        (
            "usdt_perpetual".into(),
            perpetual
                .get("result_materialization")
                .map_or(Some("full"), Value::as_str)?
                .into(),
        )
    } else {
        let result_type = if cash_candidate(&mut source, &candidate)?.is_some() {
            "cash_ledger_only".into()
        } else if let Some(path) = source.candidate_path(&candidate, DETAIL) {
            let detail = source.artifact(&path)?;
            if detail["run_id"] != run || detail["backtest_id"] != candidate {
                return None;
            }
            let body = detail.get("payload").unwrap_or(&detail);
            if body["contract_id"] == "lo2cin4bt-app-portfolio-detail-payload-v1" {
                "portfolio".into()
            } else {
                body["result_type"]
                    .as_str()
                    .unwrap_or("single_asset")
                    .into()
            }
        } else {
            let index = source.optional_json(&source.snapshot("backtest_result_index.json"))??;
            let row = index["backtests"]
                .as_array()?
                .iter()
                .find(|row| row["backtest_id"] == candidate)?;
            row["result_type"]
                .as_str()
                .filter(|kind| *kind != "usdt_perpetual")
                .unwrap_or("single_asset")
                .into()
        };
        (result_type, "full".into())
    };
    source.current().then_some(Selection {
        candidate,
        result_type,
        materialization,
    })
}

fn legacy_alias(source: &mut Source<'_>, requested: &str) -> bool {
    fn has_identity(value: &Value, requested: &str) -> bool {
        match value {
            Value::Object(obj) => obj.iter().any(|(key, value)| {
                (matches!(key.as_str(), "Backtest_id" | "backtest_id" | "strategy_id")
                    && value.as_str() == Some(requested))
                    || has_identity(value, requested)
            }),
            Value::Array(items) => items.iter().any(|item| has_identity(item, requested)),
            _ => false,
        }
    }
    [
        "run_snapshot.json",
        "strategy_run.json",
        "backtester_config.json",
        "run_config.json",
    ]
    .into_iter()
    .any(|name| {
        source
            .optional_json(&source.snapshot(name))
            .flatten()
            .is_some_and(|value| has_identity(&value, requested))
    }) || source
        .metrics()
        .is_some_and(|metrics| has_identity(&metrics["strategy_summary"], requested))
}

fn perpetual(source: &mut Source<'_>, candidate: &str) -> Option<Option<Value>> {
    let Some(path) = source.candidate_path(candidate, &[PERPETUAL]) else {
        return Some(None);
    };
    let result = source.artifact(&path)?;
    (result["schema_version"] == PERPETUAL
        && result["candidate_id"] == candidate
        && result["summary"].is_object()
        && result["execution_spec"]["account"]["identity"]["instrument"].is_string())
    .then_some(Some(result))
}

// Matrix links must also work without a pre-rendered desktop_result_response.
// Use the same candidate-bound readers as the backtest page. Do not invent
// timeline or audit rows when the retained source did not publish them.
pub(super) fn matrix_detail(
    root: &Path,
    run: &str,
    candidate: &str,
    raw: bool,
) -> Option<GatewayResponse> {
    let mut source = Source::open(root, run)?;
    if !source.has_candidate(candidate) {
        return None;
    }
    let canonical = source.canonical()?;
    if canonical["schema_version"] != "canonical_result_bundle.v1"
        || canonical["run_id"] != run || canonical["validation"]["status"] != "valid"
    {
        return None;
    }
    let mut matches = canonical["candidates"].as_array()?.iter()
        .filter(|row| row["strategy_id"] == candidate);
    let row = matches.next()?;
    if matches.next().is_some() || row["run_validation"]["result_validation"]["status"] != "valid" {
        return None;
    }
    let value = if raw {
        row.clone()
    } else if canonical["artifact_type"] == "cash_spot_bundle" {
        let cash = cash_candidate(&mut source, candidate)??;
        cash_detail(&mut source, candidate, &cash)?
    } else {
        let detail = if canonical["artifact_type"] == "perpetual_backtest_bundle" {
            let result = perpetual(&mut source, candidate)??;
            perpetual_detail(&mut source, candidate, &result)?
        } else {
            backtests::project(&mut source, candidate, &backtests::View::Initial)?
        };
        if detail["result_materialization"] == "summary_only" {
            json!({"schema_version":"candidate_detail_api.v1","run_id":run,
                "candidate_id":candidate,"status":"summary_available"})
        } else {
            json!({"schema_version":"candidate_detail_api.v2",
                "contract_id":"lo2cin4bt.candidate_detail_artifact.v1",
                "source":"legacy_candidate_detail_adapter","run_id":run,"candidate_id":candidate,
                "status":"available","validation":{"source_projection_verified":true},
                "result":detail,"timeline":detail["timeline"],"bar_time_audit":detail["bar_time_audit"]})
        }
    };
    if !source.current() {
        return None;
    }
    let mut response = native_response(StatusCode::OK, value.to_string().into());
    if raw {
        response.headers_mut().insert(hyper::header::CONTENT_DISPOSITION,
            hyper::header::HeaderValue::from_static("attachment; filename=\"candidate-detail.json\""));
    }
    Some(response)
}

pub(super) async fn native_account_read(uri: &Uri, repo: &Path) -> Option<GatewayResponse> {
    let parts = uri.path().strip_prefix("/api/app/backtests/")?.split('/').collect::<Vec<_>>();
    let (run, candidate, view) = match parts.as_slice() {
        [run, candidate] => (run, candidate, ""),
        [run, candidate, view @ ("perpetual-trade-report" | "perpetual-equity-report" | "perpetual-benchmark-report" | "perpetual-price-chart"
            | "cash-analysis" | "cash-price-chart" | "market-price-reference" | "account-benchmark-report")] => (run, candidate, *view),
        _ => return None,
    };
    let query = query_params(uri.query().unwrap_or_default())?;
    let summary = view.is_empty() && query.len() == 1
        && query.get("projection").is_some_and(|projection| projection == "summary");
    if !valid_run_id(run) || !query.is_empty() && !summary && !matches!(view, "cash-analysis" | "cash-price-chart") {
        return None;
    }
    let run = (*run).to_owned();
    let candidate = candidate_id(candidate)?;
    let view = view.to_owned();
    let repo = repo.to_owned();
    tokio::task::spawn_blocking(move || {
        let repo = repo.canonicalize().ok()?;
        let root = repo.join("outputs/app");
        let mut source = Source::open_capture(&root, &run)?;
        let registry = root.join("run_registry").join(format!("{run}.json"));
        let entry = source.optional_json(&registry)??;
        if !source.has_candidate(&candidate) {
            return None;
        }
        let payload = match (entry["execution_backend"].as_str(), view.as_str()) {
            (Some("rust_cash_ledger"), "") => {
                let cash = cash_candidate(&mut source, &candidate)??;
                cash_detail(&mut source, &candidate, &cash)?
            }
            (Some("rust_cash_ledger"), _) => {
                let kind = match view.as_str() {
                    "cash-analysis" => match query.get("view").map(String::as_str).unwrap_or("full") {
                        "full" => "cash_analysis".to_owned(),
                        "summary" => "cash_analysis_summary".to_owned(),
                        _ => return None,
                    },
                    "market-price-reference" => "cash_market_price_reference".to_owned(),
                    "account-benchmark-report" => "cash_account_benchmark_report".to_owned(),
                    "cash-price-chart" => {
                        let config = source.optional_json(&source.snapshot("strategy_run.json"))??;
                        let symbols = config["universe"]["symbols"].as_array()?;
                        let symbol = if let Some(symbol) = query.get("symbol") {
                            symbols.iter().find(|known| *known == symbol)?.as_str()?
                        } else {
                            symbols.iter().filter_map(Value::as_str).min()?
                        };
                        format!("cash_price_chart_{}", super::digest(symbol.as_bytes()))
                    }
                    _ => return None,
                };
                let mut payload = source.artifact(&source.candidate_path(&candidate, &[&kind])?)?;
                if view == "cash-price-chart" {
                    payload["instruments"].as_array_mut()?.sort_by(|left, right| {
                        left.as_str().cmp(&right.as_str())
                    });
                }
                payload
            }
            (Some("rust_perpetual_account"), "") => {
                let result = perpetual(&mut source, &candidate)??;
                perpetual_detail(&mut source, &candidate, &result)?
            }
            (Some("rust_perpetual_account"), _) if view.starts_with("perpetual-") || matches!(view.as_str(), "account-benchmark-report" | "market-price-reference") => {
                let view = if view == "account-benchmark-report" { "perpetual-benchmark-report" } else { &view };
                crate::strategy_compiler::mutating_operation(&repo, "desktop_perpetual_report",
                    json!({"app_root":root,"run_id":run,"candidate_id":candidate,"view":view}), || false, |_| {}).ok()?
            }
            _ => return None,
        };
        source.current().then(|| native_response(StatusCode::OK, serde_json::to_vec(&payload).expect("serializable account view").into()))
    }).await.ok()?
}

fn cash_candidate(source: &mut Source<'_>, candidate: &str) -> Option<Option<Value>> {
    let ledger = if let Some(matrix) =
        source.optional_json(&source.snapshot("cash_matrix_validation.json"))?
    {
        if matrix["status"] != "valid" {
            return None;
        }
        matrix["candidates"][candidate]["ledger"].clone()
    } else {
        source
            .optional_json(&source.snapshot("cash_ledger_validation.json"))?
            .unwrap_or_default()
    };
    if ledger["schema_version"] != "cash_ledger_validation.v1"
        || ledger["status"] != "valid"
        || ledger["performance_claims"] != false
        || ledger["candidate_id"] != candidate
    {
        return Some(None);
    }
    let index = source.optional_json(&source.snapshot("backtest_result_index.json"))??;
    let row = index["backtests"].as_array()?.iter().find(|row| {
        row["backtest_id"] == candidate
            && row["result_type"] == "cash_ledger_only"
            && row["performance_claims"] == false
    })?;
    Some(Some(row.clone()))
}

pub(crate) async fn screenshot_read(
    method: &Method,
    uri: &Uri,
    repo: &Path,
) -> Option<GatewayResponse> {
    if *method != Method::GET {
        return None;
    }
    if let Some(reply) = native_account_read(uri, repo).await {
        return Some(reply);
    }
    let parts = uri.path().strip_prefix(APP)?.split('/').collect::<Vec<_>>();
    let [family, run, view @ ..] = parts.as_slice() else {
        return None;
    };
    if !valid_run_id(run) {
        return None;
    }
    let params = query_params(uri.query().unwrap_or(""))?;
    let run = (*run).to_owned();
    let family = (*family).to_owned();
    let view = view
        .iter()
        .map(|segment| (*segment).to_owned())
        .collect::<Vec<_>>();
    let repo = repo.to_owned();
    tokio::task::spawn_blocking(move || {
        let repo = repo.canonicalize().ok()?;
        let root = repo.join("outputs/app");
        let mut source = Source::open_capture(&root, &run)?;
        let options = view.iter().map(String::as_str).collect::<Vec<_>>();
        let reply = match (family.as_str(), options.as_slice()) {
            ("metrics", ["overview"]) => {
                let mut overview = metrics::project_overview(source.metrics_index()?, &run)?;
                let canonical = source.canonical()?;
                if canonical["artifact_type"] == "cash_spot_bundle" {
                    overview["result_type"] = json!("cash_spot");
                    overview["source_hashes"] = canonical["result_hashes"].clone();
                    overview["candidate_metadata"] =
                        source.cash_metadata(&canonical, overview["rows"].as_array()?)?;
                }
                overview
            }
            ("metrics", ["series"]) => {
                let query = series::SeriesQuery::parse(&params)?;
                let (status, bytes) = series::screenshot_series(&root, &run, query)?;
                return Some(native_response(status, bytes));
            }
            ("metrics", ["parameter-matrix"]) => {
                let view = parameter_matrix::View::parse(&params)?;
                parameter_matrix::committed_matrix(&mut source, &repo, &view)?
            }
            ("metrics", ["portfolio-runs", candidate]) => {
                parameter_matrix::portfolio(&mut source, &candidate_id(candidate)?)?
            }
            ("backtests", [candidate, view @ ..]) => {
                let candidate = candidate_id(candidate)?;
                if !source.has_candidate(&candidate) {
                    return None;
                }
                if let Some(result) = perpetual(&mut source, &candidate)? {
                    match view {
                        [] => perpetual_detail(&mut source, &candidate, &result)?,
                        ["sections", "perpetual_fills"]
                            if params.len() == 1 && params.get("page_size")?.as_str() == "50" =>
                        {
                            perpetual_fills(&repo, &source, &candidate, &result)?
                        }
                        [report] => perpetual_unavailable(&run, &candidate, &result, report)?,
                        _ => return None,
                    }
                } else {
                    match (view, cash_candidate(&mut source, &candidate)?) {
                        ([], Some(cash)) => cash_detail(&mut source, &candidate, &cash)?,
                        (view, _) => {
                            let view = backtests::View::parse(view, &params)?;
                            backtests::project_index(&mut source, &candidate, &view, true)?
                        }
                    }
                }
            }
            _ => return None,
        };
        source.current().then(|| {
            native_response(
                StatusCode::OK,
                serde_json::to_vec(&reply)
                    .expect("serializable screenshot projection")
                    .into(),
            )
        })
    })
    .await
    .ok()?
}

fn perpetual_detail(source: &mut Source<'_>, candidate: &str, result: &Value) -> Option<Value> {
    let overview = source.metrics().unwrap_or_default();
    let row = overview["rows"]
        .as_array()
        .and_then(|rows| rows.iter().find(|row| row["backtest_id"] == candidate));
    let mut audit = json!({"available": false, "reason": "not_generated", "scope": "run"});
    if let Some(path) = source.unique_artifact_path("data_lineage_manifest_json") {
        let lineage = source.artifact(&path)?;
        if lineage["run_id"] != source.run
            || lineage["contract_id"] != "lo2cin4bt-app-data-lineage-manifest-v1"
        {
            return None;
        }
        audit = json!({
            "available": true, "scope": "run", "run_id": source.run, "candidate_audit_available": false,
            "lineage_status": lineage["lineage_status"], "coverage_level": lineage["coverage_level"],
            "audit": lineage["audit"], "input_sources": lineage["input_sources"],
            "coverage_audit_status": if lineage["audit"]["audit_available"] == true { "provided" } else { "not_provided" },
            "warnings": lineage["audit"]["warnings"],
            "seal_receipt": {"available": false, "reason": "not_declared_in_lineage"},
        });
    }
    let mut detail = json!({
        "schema_version": "perpetual_detail.v1", "result_type": "usdt_perpetual",
        "run_id": source.run, "backtest_id": candidate,
        "label": result["execution_spec"]["account"]["identity"]["instrument"],
        "summary": result["summary"], "execution_spec": result["execution_spec"], "source_audit": audit,
        "strategy_summary": overview["strategy_summary"], "annualization": row.map(|row| &row["annualization"]),
    });
    if result["result_materialization"] == "summary_only" {
        detail["result_materialization"] = json!("summary_only");
        detail["detail_available"] = json!(false);
    }
    Some(detail)
}

fn cash_detail(source: &mut Source<'_>, candidate: &str, row: &Value) -> Option<Value> {
    let canonical = source.canonical()?;
    let stats = source.metrics()?;
    let mut metadata = source.cash_metadata(&canonical, &[json!({"backtest_id": candidate})])?;
    let mut detail = metadata[candidate].take();
    let mut link = json!({
        "schema_version": "cash_performance_link.v1", "result_type": "cash_spot",
        "run_id": source.run, "candidate_id": candidate, "available": true, "status": "verified", "reason": null,
        "metric_keys": ["total_return", "cagr", "sharpe", "sortino", "max_drawdown", "calmar", "annualized_std", "std"],
    });
    for key in [
        "native_result_hash",
        "request_hash",
        "source_bundle_id",
        "source_content_hash",
        "currency",
        "money_scale",
        "performance_source_hash",
        "curve_source_hash",
        "curve_row_count",
    ] {
        link[key] = detail.get(key)?.clone();
    }
    detail.as_object_mut()?.extend(json!({
        "schema_version": "cash_ledger_detail.v1", "contract_id": "lo2cin4bt.cash-ledger-only-detail.v1",
        "result_type": "cash_ledger_only", "run_id": source.run, "backtest_id": candidate,
        "candidate_id": candidate, "label": row["strategy_display_label"].as_str().unwrap_or(candidate),
        "strategy_summary": stats["strategy_summary"], "performance_claims": false,
        "cash_performance_link": link,
    }).as_object()?.clone());
    Some(detail)
}

fn perpetual_fills(
    repo: &Path,
    source: &Source<'_>,
    candidate: &str,
    result: &Value,
) -> Option<Value> {
    let path = source.candidate_path(candidate, &["perpetual_fills.v1"])?;
    let record = source.artifact_record(&path)?;
    let reference = &result["artifacts"]["perpetual_fills"];
    if reference["row_count"] != record["row_count"]
        || reference["sha256"] != record["content_hash"]
    {
        return None;
    }
    let total = record["row_count"].as_u64()?;
    let mut page = crate::strategy_compiler::Compiler::default().operation(
        repo,
        "strategy_composition_table_view",
        json!({
            "root": source.root,
            "table": {
                "relative_path": record["relative_path"], "content_hash": record["content_hash"],
                "size_bytes": record["size_bytes"], "row_count": total, "selected_rows": total,
            },
            "selection": {"page": {"offset": 0, "limit": 50}},
        }),
    )?;
    let rows = page["rows"].take();
    if rows.as_array()?.len() as u64 != total.min(50)
        || rows
            .as_array()?
            .iter()
            .any(|row| row["Backtest_id"] != candidate)
    {
        return None;
    }
    Some(json!({
        "schema_version": "perpetual_detail_page.v1", "result_type": "usdt_perpetual",
        "run_id": source.run, "candidate_id": candidate, "section": "perpetual_fills", "rows": rows,
        "scales": result["execution_spec"]["account"]["scales"],
        "currency": result["execution_spec"]["account"]["identity"]["base_currency"],
        "pagination": {"next_cursor": null, "has_next": false, "page_size": 50, "offset": 0, "row_count": total,
            "global_row_count": total, "stable_order": "native_table_order"},
        "source": {"artifact_hash": record["content_hash"]},
    }))
}

fn perpetual_unavailable(
    run: &str,
    candidate: &str,
    result: &Value,
    report: &str,
) -> Option<Value> {
    let reason = if result["result_materialization"] == "summary_only" {
        "summary_only_replay_required"
    } else {
        "native_screenshot_projection_unavailable"
    };
    let account = &result["execution_spec"]["account"];
    let mut body = json!({
        "run_id": run, "candidate_id": candidate, "scope": "candidate",
        "currency": account["identity"]["base_currency"], "money_scale": account["scales"]["money_scale"],
        "source_hash": null, "available": false, "reason": reason,
        "capability_status": "unavailable", "statistics": null,
    });
    let fields = match report {
        "perpetual-equity-report" => json!({
            "schema_version": "perpetual_equity_report.v1", "valuation_row_count": 0,
            "definitions": {}, "months": [], "years": [], "maximum_drawdown_segment": null,
            "recovery_segments": [], "recovery_segments_omitted_count": 0, "display_points": [],
        }),
        "perpetual-trade-report" => json!({
            "schema_version": "perpetual_trade_report.v1", "histogram_basis": "net_realized_currency_amount",
            "histogram": [], "positive_top_20_percent": null, "concentration_reason": null, "cycle_row_count": null,
            "positive_lorenz": null, "positive_gini": null, "positive_lorenz_reason": reason,
        }),
        "perpetual-price-chart" => return Some(json!({"available": false, "reason": reason})),
        _ => return None,
    };
    body.as_object_mut()?.extend(fields.as_object()?.clone());
    Some(body)
}
