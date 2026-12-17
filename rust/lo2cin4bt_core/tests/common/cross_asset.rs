//! One seven-session market for both the raw field producer and sealed cash run.
use super::historical_cutoff::{account_table, config, day, SCORE, START};
use lo2cin4bt_core::{
    daily_rank::{DailyRankAccountingError, DailyRankAccountingSummary},
    run_daily_rank_accounting,
    static_exchange_calendars::{static_sessions_in_range, StaticCalendarId, StaticSessionWindow},
    yahoo_market_data_ingress::{
        YahooChartTransport, YahooChartWindow, YahooHttpError, YahooHttpResponse,
    },
    AccountingConfig,
};
use parquet::{file::reader::FileReader, record::Field};
use serde_json::{json, Value};
use std::path::Path;

const SYMBOLS: [&str; 3] = ["SPY", "XLY", "XLP"];
pub(super) const SPY_OPEN: [i32; 7] = [91, 99, 102, 106, 105, 109, 112];
const SPY_CLOSE: [i32; 7] = [100, 101, 103, 104, 110, 111, 115];
pub(super) const XLY: [i32; 7] = [108, 113, 107, 91, 115, 114, 101];

pub(super) fn sessions() -> Vec<StaticSessionWindow> {
    static_sessions_in_range(StaticCalendarId::Xnys, day(START), day(SCORE)).unwrap()
}

pub(super) fn strategy() -> Value {
    let mut c = config("SPY", START);
    c["platform"]
        .as_object_mut()
        .unwrap()
        .remove("strategy_preset_id");
    c["platform"]["display_label"] = json!("SPY | XLY/XLP ratio filter | yfinance");
    c["metadata"] = json!({"strategy_id":"g43_ratio","local_research_only":true});
    c["universe"] = json!({"symbols":SYMBOLS,"universe_policy":"all_symbols"});
    c["computed_fields"] = json!([
        {"name":"xly_xlp_ratio","op":"cross_asset.ratio","numerator_symbol":"XLY",
         "denominator_symbol":"XLP","field":"close"},
        {"name":"xly_xlp_spread","op":"cross_asset.spread","left_symbol":"XLY","right_symbol":"XLP"}
    ]);
    c["signals"] = json!({
        "entry":{"field":"xly_xlp_ratio","op":"ge","value":1.8},
        "exit":{"field":"xly_xlp_ratio","op":"lt","value":1.8}
    });
    c["allocation"] = json!({"method":"position_state","symbol":"SPY","target_weight":1.0});
    let example: Value = serde_json::from_str(include_str!(
        "../../../../backtester/contracts/strategy/examples/strategy-run-voo-gld-yfinance-daily-momentum90-sma250-rotation-example.json"
    )).unwrap();
    let mut simulation = example["simulation"].clone();
    let cap = &mut simulation["cash_quantity_capability"];
    cap["stock_price_basis_policy"] =
        c["simulation"]["cash_quantity_capability"]["stock_price_basis_policy"].clone();
    cap["fee_model"]["notional_bps"] = json!(0);
    cap["slippage_model"]["bps"] = json!(0);
    simulation["instrument_terms"] = json!(SYMBOLS.map(|symbol| json!({
        "symbol":symbol,"instrument_id":symbol,"settlement_currency":"USD",
        "corporate_action_status":"stock_basis_action_evidence"
    })));
    c["simulation"] = simulation;
    c
}

pub(super) struct Bars;

impl YahooChartTransport for Bars {
    fn fetch_chart(
        &mut self,
        symbol: &str,
        window: &YahooChartWindow,
        interval: &str,
    ) -> Result<YahooHttpResponse, YahooHttpError> {
        assert_eq!(interval, "1d");
        let calendar = static_sessions_in_range(
            StaticCalendarId::Xnys,
            window.start.date_naive(),
            day(SCORE),
        )
        .unwrap();
        let times: Vec<_> = calendar.iter().map(|s| s.open_utc.timestamp()).collect();
        let n = times.len();
        let (open, close) = match symbol {
            "SPY" => (SPY_OPEN, SPY_CLOSE),
            "XLY" => ([100; 7], XLY),
            "XLP" => ([61; 7], [60; 7]),
            _ => panic!("unexpected symbol {symbol}"),
        };
        // The portfolio loader also asks for completed sizing references.
        // Their high ratio must not create a first-session order.
        let with_history = |bars: [i32; 7]| {
            std::iter::repeat_n(bars[0], n - bars.len())
                .chain(bars)
                .collect::<Vec<_>>()
        };
        let (open, close) = (with_history(open), with_history(close));
        let body = json!({"chart":{"error":null,"result":[{
            "meta":{"symbol":symbol,"currency":"USD","exchangeTimezoneName":"America/New_York"},
            "timestamp":times,"events":{"splits":{},"dividends":{}},
            "indicators":{"quote":[{"open":open,"high":vec![120;n],"low":vec![55;n],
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

pub(super) fn rank(
    fields: &Value,
    name: &str,
) -> Result<DailyRankAccountingSummary, DailyRankAccountingError> {
    let dates: Vec<_> = sessions().into_iter().map(|s| s.session_label).collect();
    let close: Vec<_> = SPY_CLOSE
        .into_iter()
        .zip(XLY)
        .flat_map(|(spy, xly)| [spy, xly, 60])
        .collect();
    let volume: Vec<_> = (0..dates.len())
        .flat_map(|i| [1, 3, if i == 1 { 0 } else { 2 }])
        .collect();
    let input = json!({
        "config":AccountingConfig::default(), "dates":dates, "symbols":SYMBOLS, "close":close,
        "market_fields":{"volume":volume}, "top_n":3, "rank_by":name, "feature_specs":fields
    });
    run_daily_rank_accounting(serde_json::from_value(input).unwrap())
}

pub(super) fn fill_timing(root: &Path) -> Vec<Value> {
    account_table(root, "g43", "cash_fill_lineage.v1")
        .get_row_iter(None)
        .unwrap()
        .map(|row| {
            let row = row.unwrap();
            let (_, Field::Str(value)) = row
                .get_column_iter()
                .find(|(name, _)| *name == "target_timing_json")
                .unwrap()
            else {
                panic!("missing target timing")
            };
            serde_json::from_str(value).unwrap()
        })
        .collect()
}
