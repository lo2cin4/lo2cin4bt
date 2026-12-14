use super::*;

#[tokio::test]
async fn saved_source_routes_reject_invalid_identities_without_a_cache() {
    let root = tempfile::tempdir().unwrap();
    let server = gateway(root.path());
    for prefix in ["sources", "benchmarks/sources"] {
        for suffix in [
            "run/selection",
            "run/selection?candidate_id=",
            "NUL/selection?candidate_id=abc",
        ] {
            let path = format!("/api/app/compositions/{prefix}/{suffix}");
            assert_selection_error(&server, &path, "source_identity_invalid").await;
        }
    }
    assert!(!root.path().join("outputs").exists());
}

async fn assert_selection_error(server: &Gateway, url: &str, code: &str) {
    let reply = server.handle(request(Method::GET, url, "")).await;
    let status = reply.status();
    let raw = reply.into_body().collect().await.unwrap().to_bytes();
    let value: Value = serde_json::from_slice(&raw).unwrap();
    assert!(
        matches!(
            status,
            StatusCode::CONFLICT | StatusCode::UNPROCESSABLE_ENTITY
        ),
        "{status} {value}"
    );
    assert!(!value["error"]["message"].as_str().unwrap().is_empty());
    assert_eq!(
        value,
        json!({"error":{"code":code,"message":value["error"]["message"]}})
    );
}

pub(super) async fn check_fresh_selections(
    server: &Gateway,
    root: &Path,
    run: &str,
    candidates: &[Value],
) {
    let app = root.join("outputs/app");
    let cache = app.join("read_side/composition_source");
    assert!(!cache.exists());
    for (index, row) in candidates.iter().enumerate() {
        let candidate = row["backtest_id"].as_str().unwrap();
        let encoded = candidate.replace(':', "%3A");
        let suffix = format!("sources/{run}/selection?candidate_id={encoded}");
        let url = format!("/api/app/compositions/{suffix}");
        let benchmark = format!("/api/app/compositions/benchmarks/{suffix}");
        let key = crate::strategy_sources::digest(&serde_json::to_vec(&[run, candidate]).unwrap());
        let file = cache.join(format!("{key}.json"));
        assert!(!file.exists());
        let select = |path: String| async move {
            let response = server.handle(request(Method::GET, &path, "")).await;
            let status = response.status();
            let raw = response.into_body().collect().await.unwrap().to_bytes();
            let value: Value = serde_json::from_slice(&raw).unwrap();
            assert_eq!(status, StatusCode::OK, "{path} {value}");
            value
        };
        let first = select(if index == 0 {
            url.clone()
        } else {
            benchmark.clone()
        })
        .await;
        let stamp = std::fs::metadata(&file).unwrap().modified().unwrap();
        let mut stored: Value = serde_json::from_slice(&std::fs::read(&file).unwrap()).unwrap();
        let source = select(url.clone()).await;
        let comparison = select(benchmark.clone()).await;
        assert_eq!(
            source["schema_version"],
            "strategy_composition_source_selection.v1"
        );
        assert_eq!(source["identity"]["candidate_id"], candidate);
        assert_eq!(source["identity"]["run_id"], run);
        assert_eq!(source["symbols"], json!(["AAA"]));
        assert_eq!(source["calendar_id"], "XNYS");
        assert_eq!(
            comparison["schema_version"],
            "composition_benchmark_selection.v1"
        );
        assert_eq!(
            comparison["benchmark"],
            json!({"kind":"saved_strategy_nav","identity":source["identity"]})
        );
        assert_eq!(
            first,
            if index == 0 {
                source.clone()
            } else {
                comparison
            }
        );
        assert_eq!(stored["value"], source);
        assert_eq!(std::fs::metadata(&file).unwrap().modified().unwrap(), stamp);
        let files = stored["files"].as_object().unwrap();
        assert!(files.contains_key(&format!("outputs/app/result_packages/{run}.json")));
        assert!(files.contains_key(&format!("outputs/app/run_registry/{run}.json")));
        assert!(files
            .keys()
            .all(|name| name.starts_with("outputs/app/") && read_side::relative_path(name)));
        stored["value"]["valuation_currency"] = json!("forged");
        stored["files"] = json!({});
        std::fs::write(&file, stored.to_string()).unwrap();
        assert_eq!(select(url.clone()).await, source);
        assert_selection_error(server, &format!("{url}-unknown"), "source_identity_invalid").await;
        if index + 1 == candidates.len() {
            let bundle: Value = serde_json::from_slice(
                &std::fs::read(
                    app.join(format!("run_snapshots/{run}/canonical_result_bundle.json")),
                )
                .unwrap(),
            )
            .unwrap();
            let path = app.join(bundle["bundle_paths"]["asset_pnl_ledger"].as_str().unwrap());
            let mut bytes = std::fs::read(&path).unwrap();
            bytes[0] ^= 1;
            std::fs::write(&path, bytes).unwrap();
            for path in [&benchmark, &url] {
                assert_selection_error(server, path, "source_not_validated").await;
            }
            std::fs::remove_file(path).unwrap();
            assert_selection_error(server, &url, "source_ledger_missing").await;
        }
    }
    assert_eq!(cache.read_dir().unwrap().count(), candidates.len());
}
