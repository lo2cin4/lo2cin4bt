use super::*;
use crate::desktop_runner::account_sections::run;

fn query(
    app: &Path,
    run_id: &str,
    id: &Value,
    section: &str,
    options: Value,
) -> Result<Value, String> {
    run(
        json!({"app_root":app,"run_id":run_id,"candidate_id":id,"section":section,"query":options}),
        &|| false,
    )
}

#[test]
fn fresh_cash_sections_relocate_page_and_reject_changed_evidence() {
    let root = tempfile::tempdir().unwrap();
    let before = root.path().join("original");
    let moved = root.path().join("relocated cash");
    fs::create_dir(&before).unwrap();
    cash_fixture(&before);
    fs::rename(&before, &moved).unwrap();
    let app = moved.join("outputs/app");
    for name in ["cash-single", "cash-matrix"] {
        let path = app.join(format!("result_packages/{name}.json"));
        let package = read_json(&path).unwrap();
        let id = &package["candidates"][0]["candidate_id"];
        let get = |section: &str, q: Value| query(&app, name, id, section, q);
        for (section, kind) in [
            ("cash_valuation", "cash_valuation_series.v1"),
            ("cash_financial_events", "cash_financial_events.v1"),
            ("cash_orders", "cash_execution_projection.v1"),
            ("cash_fills", "cash_fill_lineage.v1"),
            ("cash_trade_cycles", "cash_execution_projection_manifest.v1"),
        ] {
            let first = get(section, json!({"page_size":"1"}))
                .unwrap_or_else(|e| panic!("{name} {section}: {e}"));
            assert_eq!(first["candidate_id"], *id);
            assert_eq!(first["section"], section);
            let rows = &first["rows"];
            if matches!(section, "cash_valuation" | "cash_financial_events") {
                let cursor = first["pagination"]["next_cursor"].as_str().unwrap();
                let next = get(section, json!({"page_size":"1","cursor":cursor})).unwrap();
                assert_eq!(next["pagination"]["cursor"], cursor);
                assert_ne!(*rows, next["rows"]);
                assert!(get(
                    section,
                    json!({"page_size":"1","cursor":format!("{cursor}x")})
                )
                .is_err());
                assert!(get(section, json!({"page_size":"2","cursor":cursor})).is_err());
                if section == "cash_valuation" {
                    assert_eq!(first["schema_version"], "cash_valuation_detail.v1");
                    assert!(rows[0]["nav_atoms"].is_string());
                    assert_eq!(first["artifact"]["row_count"], first["observed_mark_count"]);
                    assert!(crate::saved_result_path::relative_path(
                        first["artifact"]["relative_path"].as_str().unwrap()
                    ));
                } else {
                    let full = get(section, json!({})).unwrap();
                    assert_eq!(first["schema_version"], "cash_financial_detail.v1");
                    assert_eq!(full["retention"]["fill_count"], "1");
                    assert_eq!(
                        full["rows"]["fills"][0]["order_id"],
                        full["rows"]["orders"][0]["order_id"]
                    );
                    assert!(full["rows"]["fills"][0]["quantity_decimal"].is_string());
                    assert!(!full["rows"]["marks"].as_array().unwrap().is_empty());
                }
            } else {
                assert_eq!(first["available"], true);
                assert_eq!(rows.as_array().unwrap().len(), 1, "{section}");
                let next = get(section, json!({"page_size":"1","page":"2"})).unwrap();
                assert_eq!(next["pagination"]["offset"], 1);
                assert_eq!(
                    first["pagination"]["has_next"],
                    !next["rows"].as_array().unwrap().is_empty()
                );
                match section {
                    "cash_orders" => {
                        assert!(rows[0]["order"]["requested_quantity_atoms"].is_string())
                    }
                    "cash_fills" => assert_eq!(rows[0]["fill_id"], rows[0]["lineage"]["fill_id"]),
                    _ => assert_eq!(rows[0]["completed"], false),
                }
            }
            let record = package["artifacts"]
                .as_array()
                .unwrap()
                .iter()
                .find(|r| r["candidate_id"] == *id && r["artifact_type"] == kind)
                .unwrap();
            let file = app
                .join(record["relative_path"].as_str().unwrap())
                .canonicalize()
                .unwrap();
            let mut data = fs::read(&file).unwrap();
            data[0] ^= 1;
            fs::write(&file, &data).unwrap();
            assert!(get(section, json!({})).is_err());
            data[0] ^= 1;
            fs::write(&file, data).unwrap();
        }
        let mut changed = package.clone();
        changed["status"] = json!("pending");
        fs::write(&path, changed.to_string()).unwrap();
        assert!(get("cash_fills", json!({})).is_err());
        changed = package.clone();
        changed["candidates"][0]["artifact_refs"] = json!([]);
        fs::write(&path, changed.to_string()).unwrap();
        assert!(get("cash_orders", json!({})).is_err());
        changed = package.clone();
        changed["artifacts"][0]["relative_path"] = json!("../outside");
        fs::write(&path, changed.to_string()).unwrap();
        assert!(get("cash_valuation", json!({})).is_err());
    }
}

#[test]
fn fresh_perpetual_section_tabs_and_filters() {
    let root = tempfile::tempdir().unwrap();
    binance_fixture(root.path());
    let app = root.path().join("outputs/app");
    let package = read_json(&app.join("result_packages/perp-single.json")).unwrap();
    let id = &package["candidates"][0]["candidate_id"];
    let get = |section: &str, q: Value| query(&app, "perp-single", id, section, q).unwrap();
    for section in [
        "perpetual_fills",
        "perpetual_orders",
        "perpetual_trade_cycles",
        "perpetual_valuation_series",
        "perpetual_account_history",
    ] {
        let first = get(section, json!({"page_size":"1"}));
        assert_eq!(first["section"], section);
        assert_eq!(first["rows"].as_array().unwrap().len(), 1);
        if section == "perpetual_fills" {
            let selected = get(section, json!({"fill_id":first["rows"][0]["fill_id"]}));
            assert_eq!(selected["rows"], first["rows"]);
            let next = get(
                section,
                json!({"page_size":"1","cursor":first["pagination"]["next_cursor"]}),
            );
            assert_ne!(first["rows"], next["rows"]);
        } else if section == "perpetual_trade_cycles" {
            let selected = get(
                section,
                json!({"side":first["rows"][0]["side"],"sort_by":"entry_desc"}),
            );
            assert!(!selected["rows"].as_array().unwrap().is_empty());
        }
    }
}
