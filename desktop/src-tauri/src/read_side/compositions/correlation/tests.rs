use crate::read_side::{digest, ReadSide};
use http_body_util::BodyExt;
use hyper::{HeaderMap, Method, StatusCode};
use serde_json::{json, Value};
use std::{fs, path::Path};

const FILE: &str = "run_snapshots/g17/managed_artifacts/composition/manifest.json";
const ROUTE: &str = "/api/app/compositions/g17";

fn golden() -> Value {
    // Endpoints for the three series of daily returns, in quarters:
    // (-1,1,1), (-1,0,2), (1,-1,-1). Ranks include a tie in A and C.
    let p = 2. / 7_f64.sqrt();
    let s = 3_f64.sqrt() / 2.;
    let grid = |a: f64, b: f64, c: f64| [[1., a, b], [a, 1., c], [b, c, 1.]];
    json!({
        "schema_version":"composition_correlation_matrix.v1",
        "overlap_return_count":3, "valid_pair_count":3,
        "pearson":grid(p,-1.,-p), "spearman":grid(s,-1.,-s),
        "drawdown":grid(5./52_f64.sqrt(),-43./1924_f64.sqrt(),-5./37_f64.sqrt()),
        "average_pairwise_correlation":-1./3.,
        "min_pairwise_correlation":{"left":0,"right":2,"value":-1.},
        "max_pairwise_correlation":{"left":0,"right":1,"value":p},
        "diversification_ratio":(6.+7_f64.sqrt())/19_f64.sqrt(),
        "effective_strategy_count":8./3.,
        "effective_strategy_count_method":"1 / sum(w_i^2)"
    })
}

// A standalone desktop run exercises the same wire contract without a core
// dependency. The combined gates also use the actual committed core package.
fn publish(repo: &Path, matrix: Option<Value>) {
    let root = repo.join("outputs/app");
    let mut roles = serde_json::Map::new();
    for name in super::super::ROLES {
        roles.insert((*name).into(), json!({"row_count":1}));
    }
    let identities = ["alpha", "beta", "gamma"]
        .map(|id| json!({"run_id":id,"candidate_id":format!("{id}:single_backtest:fixed")}));
    let mut body = json!({
        "run_id":"g17", "schema_version":super::super::COMPOSITION,
        "identities":identities,
        "weights_bps":[5000,2500,2500],"observation_count":4,
        "aligned_period":{"kind":"fixed","seconds":86400},
        "artifacts":roles,"validation":{"status":"valid"}
    });
    if let Some(matrix) = matrix {
        body["correlation_matrix"] = matrix;
    }
    let bytes = serde_json::to_vec(&body).unwrap();
    fs::create_dir_all(root.join(FILE).parent().unwrap()).unwrap();
    fs::create_dir_all(root.join("result_packages")).unwrap();
    fs::create_dir_all(root.join("run_registry")).unwrap();
    fs::write(root.join(FILE), &bytes).unwrap();
    let package = json!({
        "schema_version":"result_package_manifest.v1","contract_id":"lo2cin4bt.result_package.v1",
        "workflow":"strategy_composition","run_id":"g17","status":"committed",
        "candidates":[{"candidate_id":"composition","artifact_refs":[FILE]}],
        "artifacts":[{"relative_path":FILE,"artifact_type":"composition_manifest","candidate_id":"composition",
            "row_count":1,"schema_version":super::super::COMPOSITION,"size_bytes":bytes.len(),
            "content_hash":format!("sha256:{}",digest(&bytes))}]
    });
    fs::write(
        root.join("result_packages/g17.json"),
        serde_json::to_vec(&package).unwrap(),
    )
    .unwrap();
}

async fn overview(reader: &ReadSide, repo: &Path) -> Option<Value> {
    let res = reader
        .get(
            &Method::GET,
            &ROUTE.parse().unwrap(),
            &HeaderMap::new(),
            repo,
        )
        .await?;
    assert_eq!(res.status(), StatusCode::OK);
    assert_eq!(res.headers()["x-lo2cin4bt-read-side"], "native");
    Some(serde_json::from_slice(&res.into_body().collect().await.unwrap().to_bytes()).unwrap())
}

fn check_values(saved: &Value) {
    let expected = golden();
    for (key, value) in expected.as_object().unwrap() {
        match key.as_str() {
            "pearson" | "spearman" | "drawdown" => {
                for i in 0..3 {
                    for j in 0..3 {
                        assert!(
                            (saved[key][i][j].as_f64().unwrap() - value[i][j].as_f64().unwrap())
                                .abs()
                                < 1e-12
                        );
                    }
                }
            }
            "max_pairwise_correlation" | "min_pairwise_correlation" => {
                assert_eq!(saved[key]["left"], value["left"]);
                assert_eq!(saved[key]["right"], value["right"]);
                assert!(
                    (saved[key]["value"].as_f64().unwrap() - value["value"].as_f64().unwrap())
                        .abs()
                        < 1e-12
                );
            }
            _ if value.is_f64() => {
                assert!((saved[key].as_f64().unwrap() - value.as_f64().unwrap()).abs() < 1e-12)
            }
            _ => assert_eq!(&saved[key], value),
        }
    }
}

#[tokio::test]
async fn g17_composition_correlation_matrix_relocation_http_and_tamper() {
    let temp = tempfile::tempdir().unwrap();
    let repo = temp.path().join("original");
    publish(&repo, Some(golden()));
    let moved = temp.path().join("組合 elsewhere");
    fs::rename(&repo, &moved).unwrap();
    assert!(!repo.exists());
    let mut roots = vec![moved];
    if let Some(path) = std::env::var_os("LO2CIN4BT_G17_FIXTURE_DIR") {
        roots.push(path.into());
    }
    for (index, root) in roots.into_iter().enumerate() {
        let reader = ReadSide::default();
        let result = overview(&reader, &root).await.unwrap();
        let file = root.join("outputs/app").join(FILE);
        let bytes = fs::read(&file).unwrap();
        let saved: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(result["correlation_matrix"], saved["correlation_matrix"]);
        check_values(&result["correlation_matrix"]);
        for (i, id) in ["alpha", "beta", "gamma"].iter().enumerate() {
            assert_eq!(result["sources"][i]["identity"]["run_id"], *id);
        }
        // Change only the ratio in a private copy. Same length, valid JSON,
        // plausible value, unchanged package digest, and a warm response cache.
        let copy = temp.path().join("tamper").join(index.to_string());
        let app = copy.join("outputs/app");
        fs::create_dir_all(app.join(FILE).parent().unwrap()).unwrap();
        fs::create_dir_all(app.join("result_packages")).unwrap();
        fs::create_dir_all(app.join("run_registry")).unwrap();
        fs::copy(
            root.join("outputs/app/result_packages/g17.json"),
            app.join("result_packages/g17.json"),
        )
        .unwrap();
        fs::write(app.join(FILE), &bytes).unwrap();
        let cached = ReadSide::default();
        overview(&cached, &copy).await.unwrap();
        let altered = String::from_utf8(bytes.clone()).unwrap().replacen(
            "\"diversification_ratio\":1.",
            "\"diversification_ratio\":2.",
            1,
        );
        assert_eq!(altered.len(), bytes.len());
        assert_ne!(altered.as_bytes(), bytes);
        fs::write(app.join(FILE), altered).unwrap();
        assert!(overview(&cached, &copy).await.is_none());
        assert!(overview(&ReadSide::default(), &copy).await.is_none());
    }
}

#[tokio::test]
async fn g17_legacy_omission_is_valid_but_malformed_matrices_are_rejected() {
    let temp = tempfile::tempdir().unwrap();
    publish(temp.path(), None);
    let legacy = overview(&ReadSide::default(), temp.path()).await.unwrap();
    assert!(legacy.get("correlation_matrix").is_none());
    for ptr in [
        "/pearson/0/1",
        "/drawdown/2",
        "/spearman/1/1",
        "/max_pairwise_correlation/right",
        "/overlap_return_count",
    ] {
        let mut matrix = golden();
        *matrix.pointer_mut(ptr).unwrap() = json!(4);
        publish(temp.path(), Some(matrix));
        assert!(
            overview(&ReadSide::default(), temp.path()).await.is_none(),
            "{ptr}"
        );
    }
}
