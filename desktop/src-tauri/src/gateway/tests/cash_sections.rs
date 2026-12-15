use super::*;
use std::fs;

#[path = "../../../examples/verify_portable/fixture.rs"]
mod fixture;

fn read(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

#[tokio::test]
async fn fresh_cash_account_pages_survive_relocation_and_reject_tampering() {
    let product = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let Some(engine) = crate::strategy_compiler::executable(&product) else {
        return;
    };
    // Isolate the loopback provider from other tests, just like the mixed-batch fixture.
    let workspace = tempfile::tempdir().unwrap();
    let Some(end) = std::env::var_os("LO2CIN4BT_CASH_TEST_END") else {
        let (origin, end) = fixture::providers(&engine, workspace.path());
        let result = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact","gateway::tests::cash_sections::fresh_cash_account_pages_survive_relocation_and_reject_tampering"])
            .env("LO2CIN4BT_RUST_ENGINE_BIN",engine)
            .env("LO2CIN4BT_CASH_TEST_END",end.as_str().unwrap())
            .env("LO2CIN4BT_YAHOO_BASE_URL",origin)
            .output().unwrap();
        assert!(
            result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
            "{} {}",
            String::from_utf8_lossy(&result.stdout),
            String::from_utf8_lossy(&result.stderr)
        );
        return;
    };
    let root = workspace.path().join("original");
    fs::create_dir_all(root.join("workspace/runs")).unwrap();
    fs::create_dir_all(root.join("outputs/app/run_registry")).unwrap();
    let (_, config) = fixture::configs(&product, json!(end.to_str().unwrap()))
        .into_iter()
        .find(|(name, _)| *name == fixture::CASH)
        .unwrap();
    fs::write(root.join(fixture::CASH), config).unwrap();
    let server = Gateway::new(root.clone(), product.clone());
    let batch = payload(
        server
            .handle(request(
                Method::POST,
                "/api/app/batches",
                &json!({"module":"autorunner","config_paths":[fixture::CASH]}).to_string(),
            ))
            .await,
    )
    .await;
    let path = format!("/api/app/batches/{}", batch["batch_id"].as_str().unwrap());
    let batch = timeout(Duration::from_secs(120), async {
        loop {
            let status = payload(server.handle(request(Method::GET, &path, "")).await).await;
            if !status["completed_at"].is_null() {
                break status;
            }
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(batch["status"], "completed", "{batch}");
    let run = batch["jobs"][0]["run_id"].as_str().unwrap();
    drop(server);
    let moved = workspace.path().join("moved workspace");
    fs::create_dir(&moved).unwrap();
    fs::rename(root.join("outputs"), moved.join("outputs")).unwrap();
    let app = moved.join("outputs/app").canonicalize().unwrap();
    let commit = app.join(format!("result_packages/{run}.json"));
    let package = read(&commit);
    let id = package["candidates"][0]["candidate_id"].as_str().unwrap();
    let base = format!("/api/app/backtests/{run}/{}", id.replace(':', "%3A"));
    let server = Gateway::new(moved, product);
    let get = |url: &str| server.handle(request(Method::GET, url, ""));
    for path in [
        format!("/api/app/metrics/{run}/overview"),
        format!("/api/app/metrics/{run}/parameter-matrix?include_benchmark=false&projection=full"),
        format!("{base}?projection=summary"),
        format!("{base}/cash-price-chart"),
        format!("{base}/cash-analysis?view=summary"),
        format!("{base}/account-benchmark-report"),
        format!("{base}/market-price-reference"),
    ] {
        assert_eq!(get(&path).await.status(), StatusCode::OK, "{path}");
    }
    let csv = get(&format!("{base}/export.csv")).await;
    assert_eq!(csv.status(), StatusCode::OK);
    let bytes = csv.into_body().collect().await.unwrap().to_bytes();
    assert!(std::str::from_utf8(&bytes).unwrap().lines().count() > 50);
    assert!(std::str::from_utf8(&bytes)
        .unwrap()
        .lines()
        .skip(1)
        .all(|line| line.ends_with(id)));
    for section in fixture::SECTIONS {
        let url = format!("{base}/sections/{section}?page=1&page_size=1");
        let body = payload(get(&url).await).await;
        fixture::check_section(&body, run, id, section);
        let next = if let Some(cursor) = body["pagination"]["next_cursor"].as_str() {
            assert_ne!(
                get(&format!("{url}&cursor={cursor}x")).await.status(),
                StatusCode::OK
            );
            format!("{url}&cursor={cursor}")
        } else {
            assert_eq!(body["pagination"]["has_next"], true);
            url.replace("page=1", "page=2")
        };
        let second = payload(get(&next).await).await;
        fixture::check_section(&second, run, id, section);
        assert_ne!(body["rows"], second["rows"]);
        let role = match section {
            "cash_valuation" => "cash_valuation_result.v1",
            "cash_financial_events" => "cash_ledger_validation_json",
            "cash_fills" => "cash_fill_lineage.v1",
            _ => "cash_execution_projection.v1",
        };
        let record = package["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["artifact_type"] == role)
            .unwrap();
        let path = app.join(record["relative_path"].as_str().unwrap());
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        assert_ne!(get(&url).await.status(), StatusCode::OK);
        bytes[0] ^= 1;
        fs::write(&path, bytes).unwrap();
    }
    let mut invalid = package.clone();
    let series = invalid["artifacts"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|row| row["artifact_type"] == "cash_valuation_series.v1")
        .unwrap();
    let file = app.join(series["relative_path"].as_str().unwrap());
    series["relative_path"] = json!("../outside.parquet");
    fs::write(&commit, invalid.to_string()).unwrap();
    let url = format!("{base}/sections/cash_valuation");
    assert_ne!(get(&url).await.status(), StatusCode::OK);
    fs::write(&commit, package.to_string()).unwrap();
    fs::rename(&file, file.with_extension("missing")).unwrap();
    assert_ne!(get(&url).await.status(), StatusCode::OK);
    fs::rename(file.with_extension("missing"), &file).unwrap();
    invalid = package;
    invalid["status"] = json!("staging");
    fs::write(&commit, invalid.to_string()).unwrap();
    for section in fixture::SECTIONS {
        assert_ne!(
            get(&format!("{base}/sections/{section}")).await.status(),
            StatusCode::OK
        );
    }
}
