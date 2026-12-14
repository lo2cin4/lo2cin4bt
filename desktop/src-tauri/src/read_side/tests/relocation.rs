use super::*;
use http_body_util::BodyExt;

const ID: &str = "example:parameter_matrix:period_10";

pub(super) fn move_outputs(repo: &Path) -> tempfile::TempDir {
    let other = tempfile::tempdir().unwrap();
    fs::rename(repo.join("outputs"), other.path().join("outputs")).unwrap();
    fs::create_dir(other.path().join("workspace")).unwrap();
    assert!(!repo.join("outputs").exists());
    other
}

async fn get(repo: &Path, route: &str) -> Option<Bytes> {
    let response = ReadSide::default()
        .get(
            &Method::GET,
            &route.parse().unwrap(),
            &hyper::HeaderMap::new(),
            repo,
        )
        .await?;
    assert_eq!(response.status(), StatusCode::OK, "{route}");
    Some(response.into_body().collect().await.unwrap().to_bytes())
}

pub(super) async fn response(repo: &Path, route: &str) -> Bytes {
    get(repo, route)
        .await
        .unwrap_or_else(|| panic!("missing {route}"))
}

fn publish(temp: &tempfile::TempDir, legacy: bool) -> Value {
    let root = app_root(temp);
    fs::create_dir(temp.path().join("workspace")).unwrap();
    let mut records = Vec::new();
    let mut save = |path: &str, kind: &str, value: Value| {
        let bytes = write_json(&root, path, &value);
        records.push(artifact(
            path,
            kind,
            value["schema_version"].as_str().unwrap(),
            &bytes,
        ));
    };
    let canonical = format!("run_snapshots/{RUN}/canonical_result_bundle.json");
    let hashes = json!(["b".repeat(64)]);
    save(
        &canonical,
        "canonical_result_bundle_json",
        json!({
            "schema_version":"canonical_result_bundle.v1","run_id":RUN,
            "artifact_type":"multi_asset_portfolio_matrix_bundle",
            "validation":{"status":"valid"},"result_hashes":hashes,
            "candidates":[{"strategy_id":ID}]
        }),
    );
    let chart = format!("chart_payloads/{RUN}");
    let curve = json!({"x":[0,1],"y":[100,105]});
    let id = digest(&serde_json::to_vec(&curve).unwrap());
    save(
        &format!("{chart}/shared_series/{id}.json"),
        "chart_shared_series_json",
        json!({
            "schema_version":"chart_shared_series.v1","contract_id":"lo2cin4bt.chart_shared_series.v1",
            "run_id":RUN,"series_id":id,"kind":"chart_xy","value":curve
        }),
    );
    let rows = json!([{"backtest_id":ID,"total_return":0.05}]);
    save(
        &format!("{chart}/metrics_overview_payload.json"),
        "metrics_overview_payload_json",
        json!({
            "schema_version":"metrics_overview_index.v1","contract_id":"lo2cin4bt.metrics_overview_index.v1",
            "run_id":RUN,"payload":{"schema_version":"1.32","run_id":RUN,"annualization":{},"rows":rows,
                "strategy_summary":{"time_context":{"timezone":"UTC"}}},
            "series":[{"backtest_id":ID,"data_ref":{
                "schema_version":"chart_shared_series_ref.v1","series_id":id,"kind":"chart_xy"}}],
            "benchmark_series":null
        }),
    );
    save(
        &format!("{chart}/parameter_matrix_payload.json"),
        "parameter_matrix_payload_json",
        json!({
            "schema_version":"3.8","contract_id":"lo2cin4bt-app-parameter-heatmap-payload-v2",
            "run_id":RUN,"rows":rows
        }),
    );
    let detail = format!("{chart}/detail.json");
    let locator = if legacy {
        json!(root.join(&canonical))
    } else {
        json!(canonical)
    };
    save(
        &detail,
        "backtest_detail_bundle_json",
        json!({
            "schema_version":"backtest_detail_index.v2","contract_id":"lo2cin4bt.backtest_detail_index.v2",
            "run_id":RUN,"backtest_id":ID,"section_refs":{},
            "payload":{"schema_version":"backtest_detail_bundle.v3",
                "contract_id":"lo2cin4bt.backtest_detail_bundle.v3","result_type":"single_asset",
                "run_id":RUN,"backtest_id":ID,"source_hashes":hashes,
                "artifact_source_refs":[locator],"ohlc":[[100,105,100,105]]}
        }),
    );
    records.last_mut().unwrap()["candidate_id"] = json!(ID);
    let mut package = commit("parameter_matrix", &records);
    package["candidates"] = json!([{"candidate_id":ID,"artifact_refs":[detail]}]);
    let registry = write_json(
        &root,
        &format!("run_registry/{RUN}.json"),
        &json!({
            "run_id":RUN,"status":"completed"
        }),
    );
    package["registry_commit_hash"] = json!(format!("sha256:{}", digest(&registry)));
    write_json(&root, &format!("result_packages/{RUN}.json"), &package);
    package
}

#[tokio::test]
async fn legacy_and_relative_packages_return_identical_http_bodies_after_move() {
    let routes = [
        format!("/api/app/metrics/{RUN}/overview"),
        format!("/api/app/metrics/{RUN}/series?candidate_ids={ID}"),
        format!("/api/app/metrics/{RUN}/parameter-matrix"),
        format!("/api/app/backtests/{RUN}/{ID}"),
    ];
    for legacy in [true, false] {
        let old = tempfile::tempdir().unwrap();
        publish(&old, legacy);
        let mut before = Vec::new();
        for route in &routes {
            before.push(response(old.path(), route).await);
        }
        let moved = move_outputs(old.path());
        for (route, expected) in routes.iter().zip(before) {
            assert_eq!(response(moved.path(), route).await, expected, "{route}");
        }
    }
}

#[tokio::test]
async fn moved_cash_views_bind_the_curve_and_performance_to_the_active_run() {
    let old = tempfile::tempdir().unwrap();
    let mut package = publish(&old, true);
    let root = old.path().join("outputs/app");
    let snapshot = format!("run_snapshots/{RUN}");
    let curve = format!("{snapshot}/managed_artifacts/equity_curve.parquet");
    let performance = format!("{snapshot}/managed_artifacts/cash_performance.v1.json");
    let raw = b"committed curve";
    let result = "a".repeat(64);
    let authority = write_json(
        &root,
        &performance,
        &json!({
            "schema_version":"cash_performance.v1","candidate_id":ID,"result_hash":result,
            "source_content_hash":"source","source_bundle_id":"bundle","request_hash":"request",
            "currency":"USD","money_scale":100,"equity_curve":{"row_count":1,"sha256":digest(raw)}
        }),
    );
    fs::write(root.join(&curve), raw).unwrap();
    let canonical = format!("{snapshot}/canonical_result_bundle.json");
    let bundle = write_json(
        &root,
        &canonical,
        &json!({
            "schema_version":"canonical_result_bundle.v1","artifact_type":"cash_spot_bundle","run_id":RUN,
            "validation":{"status":"valid"},"result_hashes":[result],"candidates":[{
                "strategy_id":ID,"source_content_hash":"source","source_bundle_id":"bundle",
                "request_hash":"request","table_paths":{"equity_curve":root.join(&curve)},
                "run_validation":{"result_validation":{"status":"valid","result_hash":result}}
            }]
        }),
    );
    let index = format!("{snapshot}/backtest_result_index.json");
    let index_bytes = write_json(
        &root,
        &index,
        &json!({
            "schema_version":"1.0",
            "backtests":[{"backtest_id":ID,"result_type":"cash_ledger_only","performance_claims":false}]
        }),
    );
    write_json(
        &root,
        &format!("{snapshot}/cash_matrix_validation.json"),
        &json!({
            "schema_version":"cash_matrix_validation.v1","status":"valid","candidates":{(ID):{
                "ledger":{"schema_version":"cash_ledger_validation.v1","candidate_id":ID,
                    "status":"valid","performance_claims":false,"source_content_hash":"source"}
            }}
        }),
    );
    let registry = write_json(
        &root,
        &format!("run_registry/{RUN}.json"),
        &json!({
            "run_id":RUN,"status":"completed","execution_backend":"rust_cash_ledger"
        }),
    );
    package["registry_commit_hash"] = json!(format!("sha256:{}", digest(&registry)));
    let records = package["artifacts"].as_array_mut().unwrap();
    records[0] = artifact(
        &canonical,
        "canonical_result_bundle_json",
        "canonical_result_bundle.v1",
        &bundle,
    );
    records.extend([
        artifact(&index, "backtest_result_index_json", "1.0", &index_bytes),
        artifact(
            &performance,
            "cash_performance.v1",
            "cash_performance.v1",
            &authority,
        ),
        artifact(&curve, "cash_equity_curve.v1", "cash_equity_curve.v1", raw),
    ]);
    write_json(&root, &format!("result_packages/{RUN}.json"), &package);
    let routes = [
        format!("/api/app/metrics/{RUN}/overview"),
        format!("/api/app/metrics/{RUN}/series?candidate_ids={ID}"),
        format!("/api/app/backtests/{RUN}/{ID}"),
    ];
    let mut before = Vec::new();
    for route in &routes {
        before.push(response(old.path(), route).await);
    }
    // Older margin packages also referenced a private SQLite journal. Its presence
    // must not change the responses served from the published cash artifacts.
    let journal = format!("{snapshot}/managed_artifacts/cash_financial_events.in_progress.sqlite3");
    let kind = "cash_account_journal.v1";
    let bytes = b"legacy journal";
    fs::write(root.join(&journal), bytes).unwrap();
    let mut record = artifact(&journal, kind, kind, bytes);
    record["candidate_id"] = json!(ID);
    package["artifacts"].as_array_mut().unwrap().push(record);
    package["candidates"][0]["artifact_refs"]
        .as_array_mut()
        .unwrap()
        .push(json!(journal));
    write_json(&root, &format!("result_packages/{RUN}.json"), &package);
    let moved = move_outputs(old.path());
    // The old location can be occupied again. Never consult it or use it as fallback.
    fs::create_dir_all(root.join(&curve).parent().unwrap()).unwrap();
    fs::write(root.join(&curve), raw).unwrap();
    fs::write(root.join(&performance), authority).unwrap();
    for (route, expected) in routes.iter().zip(before) {
        assert_eq!(response(moved.path(), route).await, expected, "{route}");
    }
    let moved_index = moved.path().join("outputs/app").join(index);
    let changed = std::str::from_utf8(&index_bytes).unwrap().replace("1.0", "1.1");
    assert_ne!(changed.as_bytes(), index_bytes);
    fs::write(&moved_index, changed).unwrap();
    for route in &routes {
        assert!(get(moved.path(), route).await.is_none(), "{route}");
    }
    fs::write(&moved_index, index_bytes).unwrap();
    fs::write(
        moved.path().join("outputs/app").join(curve),
        b"committed curvE",
    )
    .unwrap();
    for route in &routes {
        assert!(get(moved.path(), route).await.is_none(), "{route}");
    }
}

#[tokio::test]
async fn relocated_detail_rejects_same_size_tampering_and_manifest_escapes() {
    let old = tempfile::tempdir().unwrap();
    let package = publish(&old, true);
    let moved = move_outputs(old.path());
    let repo = moved.path();
    let root = repo.join("outputs/app");
    let route = format!("/api/app/backtests/{RUN}/{ID}");
    let canonical = root.join(package["artifacts"][0]["relative_path"].as_str().unwrap());
    let original = fs::read_to_string(&canonical).unwrap();
    response(repo, &route).await;
    fs::write(&canonical, original.replace("period_10", "period_11")).unwrap();
    assert!(get(repo, &route).await.is_none());
    fs::write(&canonical, original).unwrap();
    response(repo, &route).await;
    // Even an unselected extra record must fail manifest admission.
    for path in [
        "../outside.json",
        "/outside.json",
        "D:/outside.json",
        "dir/NUL.txt",
        "file:ads",
    ] {
        let mut bad = package.clone();
        bad["artifacts"]
            .as_array_mut()
            .unwrap()
            .push(artifact(path, "other", "v1", b""));
        write_json(&root, &format!("result_packages/{RUN}.json"), &bad);
        assert!(get(repo, &route).await.is_none(), "{path}");
    }
}
