use super::*;
use serde_json::json;

fn headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, "127.0.0.1:2424".parse().unwrap());
    headers
}

#[test]
fn validates_payload_and_listening_port() {
    for (body, status, message) in [
        (
            r#"{"run_id":"../escape","backtest_id":"id"}"#,
            400,
            "run_id contains unsupported characters",
        ),
        (
            r#"{"run_id":"NUL","backtest_id":"id"}"#,
            400,
            "run_id contains unsupported characters",
        ),
        (
            r#"{"run_id":"valid","backtest_id":"  "}"#,
            400,
            "backtest_id is required",
        ),
        (
            r#"{"run_id":"valid","backtest_id":"id","mosaic":"maybe"}"#,
            422,
            "Request payload does not match the API contract.",
        ),
        (
            r#"{"filename":"../a.png","data":"data:image/png,broken"}"#,
            422,
            "Request payload does not match the API contract.",
        ),
    ] {
        let failure = parse(&headers(), Some(2424), body.as_bytes())
            .err()
            .unwrap();
        assert_eq!(failure.0, status);
        assert_eq!(failure.2, message);
    }
    let long = json!({"run_id": "valid", "backtest_id": "a".repeat(501)});
    assert_eq!(
        parse(&headers(), Some(2424), long.to_string().as_bytes())
            .err()
            .unwrap()
            .0,
        400
    );
    let payload = br#"{"run_id":" valid ","backtest_id":" id ","mosaic":"on"}"#;
    let request = parse(&headers(), Some(2424), payload).ok().unwrap();
    assert_eq!(request.run, "valid");
    assert_eq!(request.candidate, "id");
    assert!(request.mosaic);
    let mismatch = parse(&headers(), Some(2425), payload).err().unwrap();
    assert_eq!(mismatch.0, 400);
    assert_eq!(
        mismatch.2,
        "Screenshot capture rejected: Host port does not match server listening port."
    );
}

#[test]
fn capture_contracts_select_the_expected_sections() {
    for (result_type, materialization, count, first) in [
        ("portfolio", "full", 10, "equity_curve.png"),
        ("single_asset", "full", 6, "equity_curve.png"),
        ("cash_spot", "full", 5, "equity_curve.png"),
        ("usdt_perpetual", "full", 7, "perpetual_summary.png"),
        (
            "usdt_perpetual",
            "summary_only",
            1,
            "perpetual_summary_replay.png",
        ),
    ] {
        let plan = plan::Plan::load(result_type, materialization).unwrap();
        assert_eq!(plan.captures.len(), count);
        assert_eq!(plan.captures[0].filename, first);
    }
    assert!(plan::Plan::load("usdt_perpetual", "invalid").is_err());
}

#[test]
fn g16_edge_cdp_screenshot_contract() {
    use base64::prelude::*;
    assert_eq!((cdp::WIDTH, cdp::HEIGHT), (1920, 1080));
    assert!(png_dimensions(PNG_HEADER).is_none());
    assert!(png_dimensions(b"imitation png").is_none());
    let png = BASE64_STANDARD.decode("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII=").unwrap();
    assert!(cdp::matches_clip(&png, &json!({"width":1,"height":1,"scale":1})));
    assert!(!cdp::matches_clip(&png, &json!({"width":2,"height":1,"scale":1})));
    let plan = plan::Plan::load("usdt_perpetual", "full").unwrap();
    let names = ["perpetual_summary","perpetual_equity_curve","perpetual_price",
        "perpetual_trade_quality","perpetual_equity_report","perpetual_source_cost","perpetual_event_detail"];
    assert_eq!(plan.captures.len(), names.len());
    for (capture, section) in plan.captures.iter().zip(names) {
        assert_eq!(capture.sections, [section]);
        assert_eq!(capture.filename, format!("{section}.png"));
    }
    let repo = tempfile::tempdir().unwrap();
    let request = CaptureRequest {
        run: "run".into(),
        candidate: "example:single_backtest:fixed".into(),
        mosaic: true,
    };
    let staging = Staging::create(repo.path(), &request.run).unwrap();
    let broken = staging.path.clone();
    let plan = plan::Plan::load("usdt_perpetual", "summary_only").unwrap();
    fs::write(staging.path.join(&plan.captures[0].filename), b"not-a-png").unwrap();
    assert!(staging
        .publish(&request, &plan, &[plan::Outcome::Captured])
        .is_err());
    assert!(!broken.exists());

    for (result_type, schema) in [
        ("single_asset", "screenshot_bundle.v1"),
        ("usdt_perpetual", "perpetual_screenshot_bundle.v1"),
    ] {
        let plan = plan::Plan::load(result_type, "full").unwrap();
        let staging = Staging::create(repo.path(), &request.run).unwrap();
        let final_path = staging.final_path.clone();
        let staging_path = staging.path.clone();
        let outcome = plan
            .captures
            .iter()
            .map(|capture| {
                if capture.required == Some(false) {
                    return plan::Outcome::Skipped("not_generated".into());
                }
                fs::write(staging.path.join(&capture.filename), &png).unwrap();
                plan::Outcome::Captured
            })
            .collect::<Vec<_>>();
        let response: Value =
            serde_json::from_slice(&staging.publish(&request, &plan, &outcome).unwrap()).unwrap();
        let manifest: Value =
            serde_json::from_slice(&fs::read(final_path.join("manifest.json")).unwrap()).unwrap();
        assert!(!staging_path.exists());
        let expected = plan.captures.iter().filter(|c|c.required != Some(false)).map(|c|c.filename.as_str()).collect::<Vec<_>>();
        assert_eq!(manifest["files"], json!(expected));
        assert_eq!(manifest["capture_id"], response["capture_id"]);
        for name in expected {
            assert!(!name.contains(['/', '\\', ':']));
            assert_eq!(png_dimensions(&fs::read(final_path.join(name)).unwrap()),Some((1,1)));
        }
        assert_eq!(response["schema_version"], schema);
        assert_eq!(response["mosaic"], true);
        assert_eq!(response["output_dir"], wire_path(&final_path));
        assert!(manifest.get("output_dir").is_none());
        assert!(
            chrono::DateTime::parse_from_rfc3339(manifest["created_at"].as_str().unwrap()).is_ok()
        );
        for (name, path) in manifest["files"]
            .as_array()
            .unwrap()
            .iter()
            .zip(response["files"].as_array().unwrap())
        {
            assert_eq!(*path, wire_path(&final_path.join(name.as_str().unwrap())));
        }
        if result_type == "usdt_perpetual" {
            assert_eq!(
                manifest["plan_schema_version"],
                "screenshot_capture_plan.v1"
            );
            assert_eq!(manifest["result_materialization"], "full");
            assert_eq!(manifest["skipped"].as_array().unwrap().len(), 6);
            assert_eq!(manifest["captures"][0]["status"], "captured");
            assert_eq!(manifest["captures"][1]["status"], "skipped");
        } else {
            assert_eq!(manifest.as_object().unwrap().len(), 7);
        }
    }
}
