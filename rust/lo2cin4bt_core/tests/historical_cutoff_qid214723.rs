//! QID-20261216-214723 — Yahoo daily stock ingress, MDBv3 and native cash replay.
#[path = "common/historical_cutoff.rs"]
mod historical_cutoff;

use chrono::{DateTime, Utc};
use historical_cutoff::*;
use lo2cin4bt_core::static_exchange_calendars::{static_sessions_in_range, StaticCalendarId};
use lo2cin4bt_core::yahoo_market_data_ingress::{
    YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{cell::Cell, fs};

const BATCH: &str = "20261216_192217_756560";

const IPO: &str = "2004-11-18";

struct Listing {
    omit: Option<&'static str>,
}

impl YahooChartTransport for Listing {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert_eq!((symbol, interval), ("GLD", "1d"));
        let start = window.start.date_naive();
        // The second request, if present, is the retrieval-time basis tail.
        assert!(start == day("2004-11-10") || start == day("2004-12-01"));
        let sessions = static_sessions_in_range(
            StaticCalendarId::Xnys,
            start.max(day(IPO)),
            day("2004-12-01"),
        )
        .unwrap();
        let times: Vec<_> = sessions
            .iter()
            .filter(|s| s.open_utc < window.end_exclusive && self.omit != Some(&s.session_label))
            .map(|s| s.open_utc.timestamp())
            .collect();
        let n = times.len();
        let close = &([105, 102, 97, 100, 101, 102, 102, 101, 100][..n]);
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":vec![100;n],"high":vec![110;n],"low":vec![95;n],
                "close":close,"volume":vec![1_000_000;n]}],"adjclose":[{"adjclose":close}]}
        }]}})
        .to_string();
        Ok(YahooHttpResponse {
            status: 200,
            body,
            retry_after_seconds: None,
        })
    }
}

fn listing_config(historical: bool) -> serde_json::Value {
    let mut c = config("GLD", IPO);
    c["allocation"]["symbol"] = json!("GLD");
    c["data"]["end_date"] = json!("2004-12-01");
    c["data"]["evaluation_window"]["score_end"] = json!("2004-11-30");
    let cap = &mut c["simulation"]["cash_quantity_capability"];
    cap["schema_version"] = json!("cash_quantity_execution.v4");
    cap["raw_price_source"]["execution_price_field"] = json!("close");
    cap["execution_timing"] = json!({"mode":"scheduled_bar_proxy",
        "reference_policy":"previous_completed_close","rebalance_ordering":"sell_then_canonical_buy"});
    let policy = c.pointer_mut(POLICY).unwrap();
    if historical {
        policy["basis_asof_date"] = json!("2004-12-01");
    } else {
        policy["basis_asof_policy"] = json!("retrieval_time");
        policy.as_object_mut().unwrap().remove("basis_asof_date");
    }
    c
}

#[test]
fn ipo_sma_starts_flat_and_replays_offline_under_both_basis_policies() {
    for historical in [false, true] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let mut c = listing_config(historical);
        execute_with(root, "listing", &c, || Listing { omit: None }, false).unwrap();
        let manifest = read(bundle(root, "listing").join("manifest.json"));
        let tables = &manifest["tables"];
        assert_eq!(tables["execution_rows"]["row_count"], 8);
        assert_eq!(tables["session_windows"]["XNYS"]["row_count"], 8);
        let original = fill_records(root, "listing");
        // The SMA crosses on Nov 23. Only the following open can fill.
        let fill_time = "2004-11-24T14:30:00Z".parse::<DateTime<Utc>>().unwrap();
        assert_eq!(
            original[0]["event_time_ns"],
            fill_time.timestamp_nanos_opt().unwrap().to_string()
        );
        pin(root, "listing", &mut c);
        execute(root, "replay", &c, None).unwrap();
        assert_eq!(fills(root, "listing"), fills(root, "replay"));
    }
}

#[test]
fn ipo_and_interior_sessions_remain_mandatory() {
    for historical in [false, true] {
        for date in [IPO, "2004-11-22"] {
            let root = tempfile::tempdir().unwrap();
            let error = execute_with(
                root.path(),
                "gap",
                &listing_config(historical),
                || Listing { omit: Some(date) },
                true,
            )
            .unwrap_err();
            assert!(
                error.contains("session coverage")
                    || error.contains("yahoo_required_bar_missing_fields"),
                "{error}"
            );
        }
    }
}

#[test]
fn ipo_first_open_cannot_size_from_an_unobserved_close() {
    let root = tempfile::tempdir().unwrap();
    let mut c = listing_config(true);
    c["platform"]
        .as_object_mut()
        .unwrap()
        .remove("strategy_preset_id");
    c["fill_model"]
        .as_object_mut()
        .unwrap()
        .remove("position_policy");
    c["platform"]["strategy_profile_id"] = json!("allocation_portfolio");
    c["platform"]["strategy_mode_id"] = json!("multi_asset_portfolio");
    c["computed_fields"] = json!([]);
    c["signals"] = json!({});
    c["allocation"] = json!({"method":"fixed_weights","weights":{"GLD":1.0},"cash_policy":"keep_unallocated_cash"});
    c["rebalance"] = json!({"trigger":{"op":"calendar.first_session"}});
    c["fill_model"]["actions"] = json!([
        {"signal":"rebalance","price":"open","offset_bars":0,"action":"set_target_weights"}
    ]);
    let error =
        execute_with(root.path(), "opening", &c, || Listing { omit: None }, false).unwrap_err();
    for part in [
        "no completed session",
        "start_date",
        "IPO",
        "offset_bars=1",
        "close execution",
    ] {
        assert!(error.contains(part), "{error}");
    }
}

#[test]
fn gld_20261216_192217_756560_seals_through_friday_and_replays_without_a_transport() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let first = "2004-11-18";
    let mut c = config("GLD", first);
    let calls = Cell::new(0);
    let before = Utc::now();
    let result = execute(
        root,
        BATCH,
        &c,
        Some(Chart {
            first,
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(result["status"], "completed");
    assert_eq!(calls.get(), 1);
    let dir = bundle(root, BATCH);
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    let p = &stock["stock_price_basis_policy"];
    let audit = &p["basis_tail"];
    let received = audit["retrieved_at_utc"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    assert!((before..=Utc::now()).contains(&received));
    assert_eq!(p["schema_version"], "stock_price_basis_policy.v3");
    assert_eq!(p["basis_asof"], SCORE);
    assert_eq!(audit["basis_asof_policy"], "historical_cutoff");
    assert_eq!(audit["score_end"], SCORE);
    assert_eq!(audit["end_exclusive"], "2026-12-12T00:00:00+00:00");
    assert_eq!(audit["timezone"], "America/New_York");
    assert_eq!(audit["engine_version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(
        audit["contract_sha256"],
        format!(
            "{:x}",
            Sha256::digest(include_bytes!(
                "../../../backtester/contracts/runtime/engine-request-v2.schema.json"
            ))
        )
    );
    assert_eq!(audit["receipts"], json!([]));
    let receipt = &p["source_cache_units"][0];
    let bytes = fs::read(
        dir.parent()
            .unwrap()
            .join(receipt["path"].as_str().unwrap()),
    )
    .unwrap();
    assert_eq!(receipt["sha256"], format!("{:x}", Sha256::digest(&bytes)));
    assert_eq!(receipt["retrieved_at_utc"], audit["retrieved_at_utc"]);
    let n = static_sessions_in_range(StaticCalendarId::Xnys, day(first), day(SCORE))
        .unwrap()
        .len();
    assert_eq!(stock["row_count"], n);
    assert_eq!(m["tables"]["execution_rows"]["row_count"], n);
    assert_eq!(actions(&dir), vec![("2026-12-10".into(), 0.0, 0.25)]);
    pin(root, BATCH, &mut c);
    execute(root, "offline", &c, None).unwrap();
    let replay = bundle(root, "offline");
    assert_eq!(m, read(replay.join("manifest.json")));
    for key in [
        "execution_rows",
        "stock_basis_action_evidence",
        "cash_execution_evidence",
    ] {
        let table = &m["tables"][key];
        let path = table["path"].as_str().unwrap();
        assert_eq!(table["logical_rows_hash"].as_str().unwrap().len(), 64);
        assert_eq!(
            fs::read(dir.join(path)).unwrap(),
            fs::read(replay.join(path)).unwrap()
        );
    }
    let original = marks(root, BATCH);
    assert!(original.iter().any(|row| row[0] > 0));
    assert_eq!(original, marks(root, "offline"));
    let executed = fills(root, BATCH);
    assert!(!executed.is_empty());
    assert_eq!(executed, fills(root, "offline"));
    println!(
        "GLD receipt {audit} basis_asof={} source_sha256={} seal={} sessions={n}",
        p["basis_asof"], receipt["sha256"], m["seal"]["content_hash"]
    );
}

#[test]
fn retrieval_time_preserves_explicit_earlier_score_end_and_separate_tail() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    c["data"]["end_date"] = json!("2026-12-10");
    c["data"]["evaluation_window"]["score_end"] = json!("2026-12-08");
    let p = c.pointer_mut(POLICY).unwrap();
    p["basis_asof_policy"] = json!("retrieval_time");
    p.as_object_mut().unwrap().remove("basis_asof_date");
    let calls = Cell::new(0);
    let before = Utc::now();
    execute(
        root,
        "legacy",
        &c,
        Some(Chart {
            cutoff: "retrieval_time",
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(calls.get(), 2);
    let m = read(bundle(root, "legacy").join("manifest.json"));
    let p = &m["tables"]["stock_basis_action_evidence"]["stock_price_basis_policy"];
    let audit = &p["basis_tail"];
    assert_eq!(audit["score_end"], "2026-12-08");
    assert_eq!(audit["end_exclusive"], "2026-12-10T00:00:00+00:00");
    assert_eq!(audit["receipts"].as_array().unwrap().len(), 1);
    let asof = p["basis_asof"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    let retrieved = audit["retrieved_at_utc"]
        .as_str()
        .unwrap()
        .parse::<DateTime<Utc>>()
        .unwrap();
    assert!(before <= asof && asof <= retrieved && retrieved <= Utc::now());
}

#[test]
fn sh_reverse_split_preserves_exact_quantity_price_and_value() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    let calls = Cell::new(0);
    execute(
        root,
        "reverse",
        &c,
        Some(Chart {
            split: Some("2026-12-10"),
            ..fixture(&calls)
        }),
    )
    .unwrap();
    assert_eq!(
        actions(&bundle(root, "reverse")),
        vec![("2026-12-10".into(), 0.25, 0.0)]
    );
    let values = marks(root, "reverse");
    let n = values.len();
    // $1,000,000 invested on Dec 9. Price scale 2, quantity scale 6, money scale 8.
    let (before, after) = (values[n - 3], values[n - 2]);
    assert_eq!((before[0], before[1]), (40_000_000_000, 2500));
    assert_eq!((after[0], after[1]), (10_000_000_000, 10000));
    for row in [before, after] {
        assert_eq!(row[0] * row[1], row[2]);
        assert_eq!(row[2], 100_000_000_000_000);
    }
    pin(root, "reverse", &mut c);
    execute(root, "offline", &c, None).unwrap();
    assert_eq!(values, marks(root, "offline"));
    assert_eq!(fills(root, "reverse"), fills(root, "offline"));
    assert_eq!(
        actions(&bundle(root, "reverse")),
        actions(&bundle(root, "offline"))
    );
}

#[test]
fn validation_only_split_affects_restoration_without_extending_execution() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("SH", START);
    let calls = Cell::new(0);
    let later = "2026-12-14";
    // A wider provider envelope must not extend the scored or required range.
    c["data"]["end_date"] = json!("2026-12-16");
    c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(later);
    execute(
        root,
        "tail",
        &c,
        Some(Chart {
            cutoff: later,
            split: Some(later),
            ..fixture(&calls)
        }),
    )
    .unwrap();
    let dir = bundle(root, "tail");
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    assert_eq!(stock["stock_price_basis_policy"]["basis_asof"], later);
    assert_eq!(
        stock["stock_price_basis_policy"]["basis_tail"]["score_end"],
        SCORE
    );
    assert_eq!(stock["row_count"], 8);
    assert_eq!(m["tables"]["execution_rows"]["row_count"], 7);
    assert_eq!(actions(&dir), vec![(later.into(), 0.25, 0.0)]);
    assert_eq!(marks(root, "tail").last().unwrap()[1], 2500);
    pin(root, "tail", &mut c);
    execute(root, "replay-tail", &c, None).unwrap();
    assert_eq!(marks(root, "tail"), marks(root, "replay-tail"));
    c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(SCORE);
    let error = execute(root, "changed", &c, None).unwrap_err();
    assert!(error.contains("basis_asof"), "{error}");
}

#[test]
fn missing_execution_or_basis_prices_fail_before_sealing() {
    for (issue, cutoff) in [
        ("2026-12-10", SCORE),
        ("2026-12-14", "2026-12-14"),
        ("first", SCORE),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut c = config("GLD", START);
        c.pointer_mut(POLICY).unwrap()["basis_asof_date"] = json!(cutoff);
        let calls = Cell::new(0);
        let error = execute(
            root.path(),
            "bad",
            &c,
            Some(Chart {
                missing: Some(issue),
                cutoff,
                ..fixture(&calls)
            }),
        )
        .unwrap_err();
        let date = if issue == "first" { START } else { issue };
        let range = format!("{START}..{}", day(cutoff).succ_opt().unwrap());
        for part in ["GLD", date, "close", "adjclose", &range] {
            assert!(error.contains(part), "{error}");
        }
        assert_eq!(calls.get(), 1);
    }
}

#[test]
fn invalid_or_ambiguous_cutoffs_fail_before_acquisition() {
    for (mode, date, expected) in [
        ("historical_cutoff", Some("2026-12-10"), "score_end"),
        ("historical_cutoff", Some("2026-02-29"), "basis_asof_date"),
        ("historical_cutoff", Some("2026-2-01"), "basis_asof_date"),
        ("historical_cutoff", None, "basis_asof_date"),
        ("retrieval_time", Some(SCORE), "basis_asof_date"),
        ("guess", None, "basis_asof_policy"),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut c = config("GLD", START);
        let p = c.pointer_mut(POLICY).unwrap();
        p["basis_asof_policy"] = json!(mode);
        if let Some(date) = date {
            p["basis_asof_date"] = json!(date);
        } else {
            p.as_object_mut().unwrap().remove("basis_asof_date");
        }
        let error = execute(root.path(), "invalid", &c, None).unwrap_err();
        assert!(error.contains(expected), "{error}");
    }
}

#[test]
fn tampering_with_one_byte_of_a_table_or_receipt_blocks_reuse() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let mut c = config("GLD", START);
    let calls = Cell::new(0);
    execute(root, "source", &c, Some(fixture(&calls))).unwrap();
    pin(root, "source", &mut c);
    let dir = bundle(root, "source");
    let m = read(dir.join("manifest.json"));
    let stock = &m["tables"]["stock_basis_action_evidence"];
    let receipt = &stock["stock_price_basis_policy"]["source_cache_units"][0];
    for (id, path) in [
        ("bad-stock", dir.join(stock["path"].as_str().unwrap())),
        (
            "bad-raw",
            dir.parent()
                .unwrap()
                .join(receipt["path"].as_str().unwrap()),
        ),
        ("bad-seal", dir.join("manifest.json")),
    ] {
        let mut bytes = fs::read(&path).unwrap();
        bytes[0] ^= 1;
        fs::write(&path, &bytes).unwrap();
        let error = execute(root, id, &c, None).unwrap_err();
        assert!(error.contains("SHA-256"), "{error}");
        assert!(!snapshot(root, id).join("market_data_bundle").exists());
        bytes[0] ^= 1;
        fs::write(path, bytes).unwrap();
    }
}
