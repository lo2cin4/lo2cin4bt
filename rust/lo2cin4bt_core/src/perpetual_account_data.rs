//! Sealed account inputs, deliberately unavailable as strategy features.
//! Historical settlement time is not evidence of historical publication time.
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs::OpenOptions,
    io::{Read, Write},
    path::Path,
};

const SCHEMA: &str = "perpetual_account_inputs.v1";
const FILE: &str = "perpetual_account_inputs.json";
const MAX_BYTES: u64 = 32 * 1024 * 1024;
const MAX_ROWS: usize = 100_000;
const PAGE_ROWS: usize = 1000;

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountInputConfig {
    pub schema_version: String,
    pub mark_interval: String,
}

impl AccountInputConfig {
    pub fn interval_ms(&self) -> Result<i64, String> {
        if self.schema_version != SCHEMA {
            return Err("account_inputs schema_version invalid".into());
        }
        match self.mark_interval.as_str() {
            "1m" => Ok(60_000),
            "3m" => Ok(180_000),
            "5m" => Ok(300_000),
            "15m" => Ok(900_000),
            "30m" => Ok(1_800_000),
            "1h" => Ok(3_600_000),
            _ => Err("account_inputs mark_interval must be 1m/3m/5m/15m/30m/1h".into()),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountInputDescriptor {
    pub schema_version: String,
    pub path: String,
    pub content_hash: String,
    pub byte_count: u64,
    pub event_count: usize,
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    pub mark_interval: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FundingEvent {
    pub symbol: String,
    pub funding_time_ms: i64,
    pub rate: String,
    pub settlement_mark: String,
    pub rate_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mark_source: Option<FundingMarkSource>,
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct MarkBar {
    pub symbol: String,
    pub open_time_ms: i64,
    pub close_time_ms: i64,
    pub available_at_proxy_ms: i64,
    pub open: String,
    pub high: String,
    pub low: String,
    pub close: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct AccountInputPack {
    pub schema_version: String,
    pub provider_id: String,
    pub market_type: String,
    pub symbols: Vec<String>,
    pub start_ms: i64,
    pub end_exclusive_ms: i64,
    pub mark_interval: String,
    pub retrieved_at_ms: i64,
    pub strategy_access: String,
    pub funding_time_policy: String,
    pub mark_time_policy: String,
    pub publication_time_evidence: String,
    pub source_response_hash: String,
    pub funding: Vec<FundingEvent>,
    pub marks: Vec<MarkBar>,
}


#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag="mode", rename_all="snake_case", deny_unknown_fields)]
pub enum FundingMarkSource {
    CompletedMarkBarCloseProxy { original_mark_price:String, mark_bar:MarkBar },
    InitialFlatSkip { original_mark_price:String, window_start_ms:i64 },
}

pub fn resolve_funding_marks(pack:&mut AccountInputPack)->Result<(),String> {
    resolve_funding_marks_with_boundary(pack, &std::collections::BTreeMap::new())
}

fn resolve_funding_marks_with_boundary(
    pack: &mut AccountInputPack,
    boundary_marks: &std::collections::BTreeMap<String, MarkBar>,
) -> Result<(), String> {
    let mut by_symbol=std::collections::BTreeMap::<&str,Vec<&MarkBar>>::new();
    for bar in &pack.marks {by_symbol.entry(&bar.symbol).or_default().push(bar);}
    for event in &mut pack.funding {
        if !event.settlement_mark.is_empty() {decimal(&event.settlement_mark,true)?;continue;}
        let bars=by_symbol.get(event.symbol.as_str()).ok_or_else(||fail("missing funding mark symbol"))?;
        let index=bars.partition_point(|bar|bar.available_at_proxy_ms<=event.funding_time_ms);
        if event.funding_time_ms==pack.start_ms {
            event.mark_source=Some(FundingMarkSource::InitialFlatSkip {original_mark_price:event.settlement_mark.clone(),window_start_ms:pack.start_ms});
        } else if index>0 {
            let bar=bars[index-1];
            if event.funding_time_ms-bar.available_at_proxy_ms>3_600_000 {return Err(fail("missing funding mark: completed mark is stale"));}
            event.mark_source=Some(FundingMarkSource::CompletedMarkBarCloseProxy {original_mark_price:event.settlement_mark.clone(),mark_bar:bar.clone()});
            event.settlement_mark=bar.close.clone();
        } else if let Some(bar) = boundary_marks.get(&event.symbol) {
            event.mark_source = Some(FundingMarkSource::CompletedMarkBarCloseProxy {
                original_mark_price: event.settlement_mark.clone(), mark_bar: bar.clone(),
            });
            event.settlement_mark = bar.close.clone();
        } else {return Err(fail("missing funding mark: no already completed mark"));}
    }
    Ok(())
}

fn validate_funding_mark_source(pack:&AccountInputPack, marks:&std::collections::BTreeMap<(&str,i64),&MarkBar>, row:&FundingEvent, step:i64)->Result<(),String> {
 match &row.mark_source {
  None => {decimal(&row.settlement_mark,true)?;},
  Some(FundingMarkSource::CompletedMarkBarCloseProxy {original_mark_price,mark_bar}) => {
   let boundary = mark_bar.available_at_proxy_ms == pack.start_ms
        && pack.start_ms < row.funding_time_ms && row.funding_time_ms - pack.start_ms < step
        && mark_bar.open_time_ms >= 0 && mark_bar.open_time_ms.checked_add(step) == Some(pack.start_ms)
        && mark_bar.close_time_ms == pack.start_ms - 1;
   let sealed_mark = marks.get(&(row.symbol.as_str(), mark_bar.available_at_proxy_ms));
   // Only a legacy opening proxy may have no separate sealed mark row.
   if !original_mark_price.is_empty()
       || mark_bar.symbol != row.symbol
       || mark_bar.available_at_proxy_ms > row.funding_time_ms
       || row.funding_time_ms - mark_bar.available_at_proxy_ms > 3_600_000
       || mark_bar.close != row.settlement_mark
       || sealed_mark.map_or(!boundary, |sealed| *sealed != mark_bar)
   {
       return Err(fail("funding proxy source/time differs"));
   }
   if boundary {
       validate_prices(&mark_bar.open, &mark_bar.high, &mark_bar.low, &mark_bar.close)?;
   }
   decimal(&row.settlement_mark,true)?;
  },
  Some(FundingMarkSource::InitialFlatSkip {original_mark_price,window_start_ms}) => {
   if !original_mark_price.is_empty() || !row.settlement_mark.is_empty() || *window_start_ms!=pack.start_ms || row.funding_time_ms!=pack.start_ms || marks.range((row.symbol.as_str(),i64::MIN)..(row.symbol.as_str(),row.funding_time_ms)).next().is_some() {return Err(fail("initial funding skip source/boundary differs"));}
  },
 }
 Ok(())
}

fn fail(message: &str) -> String {
    format!("perpetual account_inputs: {message}")
}

// Compare decimal values exactly at an explicit 18-place bound, never via f64.
fn decimal(raw: &str, positive: bool) -> Result<i128, String> {
    if raw.len() > 38 || raw.is_empty() {
        return Err(fail("invalid decimal"));
    }
    let (negative, body) = raw.strip_prefix('-').map_or((false, raw), |s| (true, s));
    let pieces: Vec<_> = body.split('.').collect();
    if pieces.len() > 2
        || pieces
            .iter()
            .any(|s| s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit()))
    {
        return Err(fail("invalid decimal"));
    }
    let fraction = pieces.get(1).copied().unwrap_or("");
    if fraction.len() > 18 || pieces[0].len() > 18 {
        return Err(fail("decimal precision exceeds contract"));
    }
    let integer = pieces[0]
        .parse::<i128>()
        .map_err(|_| fail("invalid decimal"))?;
    let frac = if fraction.is_empty() {
        0
    } else {
        fraction
            .parse::<i128>()
            .map_err(|_| fail("invalid decimal"))?
    };
    let value = integer * 10_i128.pow(18) + frac * 10_i128.pow(18 - fraction.len() as u32);
    let value = if negative { -value } else { value };
    if positive && value <= 0 {
        return Err(fail("price must be positive"));
    }
    Ok(value)
}

/// Exact conversion for account consumers of validated decimal source fields.
/// Rejects excess precision instead of silently rounding source evidence.
pub fn decimal_to_atoms(raw: &str, scale: u32, positive: bool) -> Result<i64, String> {
    if scale > 18 {
        return Err(fail("account scale exceeds 18"));
    }
    let value = decimal(raw, positive)?;
    let divisor = 10_i128.pow(18 - scale);
    if value % divisor != 0 {
        return Err(fail("source decimal exceeds account precision"));
    }
    i64::try_from(value / divisor).map_err(|_| fail("source decimal exceeds account atom range"))
}

fn text(row: &Value, key: &str) -> Result<String, String> {
    row.get(key)
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| fail("missing funding text field"))
}

fn validate_window(
    symbols: &[String],
    start: i64,
    end: i64,
    retrieved: i64,
    step: i64,
) -> Result<(), String> {
    if symbols.is_empty()
        || symbols.len() > 64
        || symbols.iter().any(|s| {
            s.is_empty()
                || s.len() > 40
                || !s
                    .bytes()
                    .all(|b| b.is_ascii_uppercase() || b.is_ascii_digit())
        })
        || symbols.iter().collect::<BTreeSet<_>>().len() != symbols.len()
    {
        return Err(fail("invalid symbols"));
    }
    if start < 0 || end <= start || end > retrieved || start % step != 0 || end % step != 0 {
        return Err(fail("window must contain closed, aligned mark intervals"));
    }
    let rows = ((end - start) / step) as u64;
    if rows > MAX_ROWS as u64 / symbols.len() as u64 {
        return Err(fail("mark rows exceed 100000; split the data window"));
    }
    Ok(())
}

/// Page the existing connector's two public endpoints. End is exclusive throughout.
/// Funding uses returned event times, never an assumed eight-hour schedule.
pub fn collect<F>(
    config: &AccountInputConfig,
    symbols: &[String],
    start: i64,
    end: i64,
    retrieved: i64,
    fetch: F,
    canceled: &dyn Fn() -> bool,
) -> Result<AccountInputPack, String>
where
    F: FnMut(&str, &str, i64, i64) -> Result<Value, String>,
{
    collect_with_opening_mark(config, symbols, start, end, retrieved, fetch, canceled, false)
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn collect_with_opening_mark<F>(
    config: &AccountInputConfig,
    symbols: &[String],
    start: i64,
    end: i64,
    retrieved: i64,
    mut fetch: F,
    canceled: &dyn Fn() -> bool,
    require_opening_mark: bool,
) -> Result<AccountInputPack, String>
where
    F: FnMut(&str, &str, i64, i64) -> Result<Value, String>,
{
    let step = config.interval_ms()?;
    validate_window(symbols, start, end, retrieved, step)?;
    let mut pack = AccountInputPack {
        schema_version: SCHEMA.into(),
        provider_id: "binance".into(),
        market_type: "usdt_perpetual".into(),
        symbols: symbols.to_vec(),
        start_ms: start,
        end_exclusive_ms: end,
        mark_interval: config.mark_interval.clone(),
        retrieved_at_ms: retrieved,
        strategy_access: "forbidden".into(),
        funding_time_policy: "exchange_settlement_time".into(),
        mark_time_policy: "bar_end_proxy".into(),
        publication_time_evidence: "not_provided_by_historical_api".into(),
        source_response_hash: String::new(),
        funding: Vec::new(),
        marks: Vec::new(),
    };
    let mut source_hash = Sha256::new();
    let mut boundary_marks = std::collections::BTreeMap::new();
    for symbol in symbols {
        for kind in ["fundingRate", "markPriceKlines"] {
            let mut cursor = start;
            // A nonzero offset into the first mark interval may still carry
            // funding. Seal the last bar already complete at the left edge.
            if kind == "markPriceKlines" && (require_opening_mark || pack.funding.iter().any(|row| {
                row.symbol == *symbol && row.settlement_mark.is_empty()
                    && row.funding_time_ms > start && row.funding_time_ms - start < step
            })) {
                cursor = start.checked_sub(step).filter(|time| *time >= 0)
                    .ok_or_else(|| fail("missing mark preceding the account window"))?;
            }
            while cursor < end {
                if canceled() {
                    return Err(fail("download canceled"));
                }
                let page = fetch(kind, symbol, cursor, end - 1)?;
                // Hash parsed source responses and their request identity, preserving decimal strings.
                let source = serde_json::to_vec(&(kind, symbol, cursor, end - 1, &page))
                    .map_err(|e| e.to_string())?;
                source_hash.update((source.len() as u64).to_le_bytes());
                source_hash.update(source);
                let rows = page
                    .as_array()
                    .ok_or_else(|| fail("provider response is not an array"))?;
                if rows.len() > PAGE_ROWS {
                    return Err(fail("provider page exceeds requested limit"));
                }
                let mut next = cursor;
                for row in rows {
                    if pack.funding.len() + pack.marks.len() >= MAX_ROWS {
                        return Err(fail("total event budget exceeded"));
                    }
                    if kind == "fundingRate" {
                        let time = row
                            .get("fundingTime")
                            .and_then(Value::as_i64)
                            .ok_or_else(|| fail("invalid funding time"))?;
                        if text(row, "symbol")? != *symbol || time < next || time >= end {
                            return Err(fail("funding symbol/time/order mismatch"));
                        }
                        let rate = text(row, "fundingRate")?;
                        decimal(&rate, false)?;
                        let mark = text(row, "markPrice")?;
                        if !mark.is_empty() {decimal(&mark, true).map_err(|e|format!("{e}: funding.markPrice symbol={symbol} time={time} value={mark:?}"))?;}
                        let rate_type = match row.get("rateType") {
                            None | Some(Value::Null) => None,
                            Some(Value::String(s)) if !s.is_empty() && s.len() <= 64 => {
                                Some(s.clone())
                            }
                            _ => return Err(fail("invalid funding rateType")),
                        };
                        pack.funding.push(FundingEvent {
                            symbol: symbol.clone(),
                            funding_time_ms: time,
                            rate,
                            settlement_mark: mark,
                            rate_type,
                            mark_source:None,
                        });
                        next = time
                            .checked_add(1)
                            .ok_or_else(|| fail("funding timestamp overflow"))?;
                    } else {
                        let fields = row
                            .as_array()
                            .filter(|r| r.len() == 12)
                            .ok_or_else(|| fail("invalid mark tuple"))?;
                        let open = fields[0]
                            .as_i64()
                            .ok_or_else(|| fail("invalid mark open time"))?;
                        let close = fields[6]
                            .as_i64()
                            .ok_or_else(|| fail("invalid mark close time"))?;
                        if open != next
                            || close
                                != open
                                    .checked_add(step - 1)
                                    .ok_or_else(|| fail("mark time overflow"))?
                            || close >= end
                        {
                            return Err(fail(
                                "mark grid missing, duplicate, unclosed or out of order",
                            ));
                        }
                        let prices: Vec<String> = fields[1..5]
                            .iter()
                            .map(|v| {
                                v.as_str()
                                    .map(str::to_string)
                                    .ok_or_else(|| fail("mark price is not decimal text"))
                            })
                            .collect::<Result<_, _>>()?;
                        validate_prices(&prices[0], &prices[1], &prices[2], &prices[3])?;
                        let mark = MarkBar {
                            symbol: symbol.clone(),
                            open_time_ms: open,
                            close_time_ms: close,
                            available_at_proxy_ms: close + 1,
                            open: prices[0].clone(),
                            high: prices[1].clone(),
                            low: prices[2].clone(),
                            close: prices[3].clone(),
                        };
                        if open < start && !require_opening_mark {
                            boundary_marks.insert(symbol.clone(), mark);
                        } else {
                            pack.marks.push(mark);
                        }
                        next = close + 1;
                    }
                }
                if kind == "markPriceKlines" && next < end && rows.len() < PAGE_ROWS {
                    return Err(fail("mark coverage incomplete"));
                }
                if rows.len() < PAGE_ROWS {
                    break;
                }
                if next <= cursor {
                    return Err(fail("pagination made no progress"));
                }
                cursor = next;
            }
        }
    }
    pack.source_response_hash = format!("{:x}", source_hash.finalize());
    resolve_funding_marks_with_boundary(&mut pack, &boundary_marks)?;
    validate_pack(&pack)?;
    Ok(pack)
}

#[test]
fn archive_opening_mark_is_a_completed_real_bar_even_at_exact_funding_boundary() {
    let config = AccountInputConfig { schema_version: SCHEMA.into(), mark_interval: "1m".into() };
    let symbol = "EXAMPLEUSDT".to_string();
    let fetch = |kind: &str, symbol: &str, start, _| {
        if kind == "fundingRate" {
            return Ok(serde_json::json!([{"symbol":symbol,"fundingTime":60000,"fundingRate":"0.001","markPrice":""}]));
        }
        assert_eq!(start, 0);
        Ok(serde_json::json!([
            [0,"100","102","99","101","0",59999,"0",0,"0","0","0"],
            [60000,"101","103","100","102","0",119999,"0",0,"0","0","0"]
        ]))
    };
    let mut pack = collect_with_opening_mark(&config, &[symbol], 60_000, 120_000, 120_001, fetch, &|| false, true).unwrap();
    assert_eq!(pack.marks.len(), 2);
    assert_eq!(pack.marks[0].available_at_proxy_ms, pack.start_ms);
    assert!(pack.marks[0].close_time_ms < pack.start_ms);
    assert!(matches!(pack.funding[0].mark_source, Some(FundingMarkSource::InitialFlatSkip {..})));
    pack.marks[0].available_at_proxy_ms += 1;
    assert!(validate_pack(&pack).is_err());
}

#[test]
fn funding_just_after_window_start_has_prior_closed_mark() {
    let config = AccountInputConfig { schema_version: SCHEMA.into(), mark_interval: "1m".into() };
    let symbol = "EXAMPLEUSDT".to_string();
    let mut requested_mark_start = None;
    let mut pack = collect(&config, &[symbol], 60_000, 120_000, 120_001, |kind, symbol, start, _| {
        if kind == "fundingRate" {
            return Ok(serde_json::json!([{"symbol":symbol,"fundingTime":60001,"fundingRate":"0.001","markPrice":""}]));
        }
        requested_mark_start = Some(start);
        Ok(serde_json::json!([
            [0,"100","102","99","101","0",59999,"0",0,"0","0","0"],
            [60000,"101","103","100","102","0",119999,"0",0,"0","0","0"]
        ]))
    }, &|| false).unwrap();
    assert_eq!(requested_mark_start, Some(0));
    assert_eq!(pack.marks.len(), 1);
    assert_eq!(pack.funding[0].settlement_mark, "101");
    assert!(matches!(pack.funding[0].mark_source,
        Some(FundingMarkSource::CompletedMarkBarCloseProxy {ref mark_bar,..})
            if mark_bar.available_at_proxy_ms == 60_000));
    if let Some(FundingMarkSource::CompletedMarkBarCloseProxy {mark_bar,..}) = &mut pack.funding[0].mark_source {
        mark_bar.available_at_proxy_ms = 60_002;
    }
    assert!(validate_pack(&pack).is_err());
}

#[test]
fn opening_funding_proxy_must_match_the_sealed_mark_when_present() {
    let config = AccountInputConfig { schema_version: SCHEMA.into(), mark_interval: "1m".into() };
    let fetch = |kind: &str, symbol: &str, _, _| {
        if kind == "fundingRate" {
            return Ok(serde_json::json!([
                {"symbol": symbol, "fundingTime": 60_001, "fundingRate": "0.001", "markPrice": ""}
            ]));
        }
        Ok(serde_json::json!([
            [0, "100", "103", "99", "101", "0", 59_999, "0", 0, "0", "0", "0"],
            [60_000, "101", "103", "100", "102", "0", 119_999, "0", 0, "0", "0", "0"]
        ]))
    };
    let symbols = ["EXAMPLEUSDT".into()];
    let pack = collect_with_opening_mark(
        &config, &symbols, 60_000, 120_000, 120_001, fetch, &|| false, true,
    ).unwrap();
    assert_eq!(pack.marks[0].close, "101");
    assert_eq!(pack.funding[0].settlement_mark, "101");
    assert_eq!(pack.marks[0].close_time_ms, 59_999);
    validate_pack(&pack).unwrap();

    let legacy = collect(&config, &symbols, 60_000, 120_000, 120_001, fetch, &|| false).unwrap();
    assert_eq!(legacy.marks, pack.marks[1..]);
    assert_eq!(legacy.funding[0].mark_source, pack.funding[0].mark_source);
    validate_pack(&legacy).unwrap();

    let mut forged = pack.clone();
    let funding = &mut forged.funding[0];
    let Some(FundingMarkSource::CompletedMarkBarCloseProxy { mark_bar, .. }) = &mut funding.mark_source else {
        panic!("expected a completed opening mark proxy");
    };
    mark_bar.close = "102".into();
    funding.settlement_mark = "102".into();
    assert!(validate_pack(&forged).unwrap_err().contains("funding proxy source/time differs"));

    let mut forged = pack;
    let Some(FundingMarkSource::CompletedMarkBarCloseProxy { mark_bar, .. }) = &mut forged.funding[0].mark_source else {
        panic!("expected a completed opening mark proxy");
    };
    mark_bar.high = "104".into();
    assert!(validate_pack(&forged).unwrap_err().contains("funding proxy source/time differs"));
}

fn validate_prices(open: &str, high: &str, low: &str, close: &str) -> Result<(), String> {
    let (o, h, l, c) = (
        decimal(open, true)?,
        decimal(high, true)?,
        decimal(low, true)?,
        decimal(close, true)?,
    );
    if l > o || l > c || h < o || h < c || l > h {
        return Err(fail("invalid mark OHLC"));
    }
    Ok(())
}

fn is_hash(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn validate_descriptor(desc: &AccountInputDescriptor) -> Result<(), String> {
    AccountInputConfig {
        schema_version: desc.schema_version.clone(),
        mark_interval: desc.mark_interval.clone(),
    }
    .interval_ms()?;
    if desc.path != FILE
        || !is_hash(&desc.content_hash)
        || desc.byte_count == 0
        || desc.byte_count > MAX_BYTES
        || desc.event_count == 0
        || desc.event_count > MAX_ROWS
        || desc.start_ms < 0
        || desc.end_exclusive_ms <= desc.start_ms
    {
        return Err(fail("invalid artifact descriptor"));
    }
    Ok(())
}

fn validate_pack(pack: &AccountInputPack) -> Result<(), String> {
    let funding_marks:std::collections::BTreeMap<(&str,i64),&MarkBar>=pack.marks.iter().map(|bar|((bar.symbol.as_str(),bar.available_at_proxy_ms),bar)).collect();

    let step = AccountInputConfig {
        schema_version: pack.schema_version.clone(),
        mark_interval: pack.mark_interval.clone(),
    }
    .interval_ms()?;
    validate_window(
        &pack.symbols,
        pack.start_ms,
        pack.end_exclusive_ms,
        pack.retrieved_at_ms,
        step,
    )?;
    if pack.provider_id != "binance"
        || pack.market_type != "usdt_perpetual"
        || pack.strategy_access != "forbidden"
        || pack.funding_time_policy != "exchange_settlement_time"
        || pack.mark_time_policy != "bar_end_proxy"
        || pack.publication_time_evidence != "not_provided_by_historical_api"
        || !is_hash(&pack.source_response_hash)
        || pack.funding.len() + pack.marks.len() > MAX_ROWS
    {
        return Err(fail("invalid source/time/access policy"));
    }
    let mut funding_index = 0;
    let mut mark_index = 0;
    for symbol in &pack.symbols {
        let beginning = funding_index;
        let mut previous = pack.start_ms - 1;
        while let Some(row) = pack
            .funding
            .get(funding_index)
            .filter(|r| &r.symbol == symbol)
        {
            if row.funding_time_ms <= previous || row.funding_time_ms >= pack.end_exclusive_ms {
                return Err(fail("invalid funding event order/window"));
            }
            decimal(&row.rate, false)?;
            validate_funding_mark_source(pack,&funding_marks,row,step)?;
            if row
                .rate_type
                .as_ref()
                .is_some_and(|s| s.is_empty() || s.len() > 64)
            {
                return Err(fail("invalid funding rateType"));
            }
            previous = row.funding_time_ms;
            funding_index += 1;
        }
        // An empty historical response is not proof of a zero funding charge.
        if beginning == funding_index {
            return Err(fail(
                "funding coverage unproven: no settlement event for symbol/window",
            ));
        }
        let mut expected = pack.start_ms;
        if let Some(row) = pack.marks.get(mark_index).filter(|r| &r.symbol == symbol && r.open_time_ms < expected) {
            if row.open_time_ms.checked_add(step) != Some(expected)
                || row.close_time_ms != expected - 1 || row.available_at_proxy_ms != expected
            {
                return Err(fail("invalid opening mark clock"));
            }
            validate_prices(&row.open, &row.high, &row.low, &row.close)?;
            mark_index += 1;
        }
        while let Some(row) = pack.marks.get(mark_index).filter(|r| &r.symbol == symbol) {
            let next = expected
                .checked_add(step)
                .ok_or_else(|| fail("mark time overflow"))?;
            if row.open_time_ms != expected
                || row.close_time_ms != next - 1
                || row.available_at_proxy_ms != next
                || row.available_at_proxy_ms > pack.end_exclusive_ms
            {
                return Err(fail("invalid mark time/coverage"));
            }
            validate_prices(&row.open, &row.high, &row.low, &row.close)?;
            expected = next;
            mark_index += 1;
        }
        if expected != pack.end_exclusive_ms {
            return Err(fail("mark coverage incomplete"));
        }
    }
    if funding_index != pack.funding.len() || mark_index != pack.marks.len() {
        return Err(fail("unexpected or unordered symbol"));
    }
    Ok(())
}

pub fn write_artifact(
    root: &Path,
    pack: &AccountInputPack,
) -> Result<AccountInputDescriptor, String> {
    validate_pack(pack)?;
    let bytes = serde_json::to_vec(pack).map_err(|e| e.to_string())?;
    if bytes.len() as u64 > MAX_BYTES {
        return Err(fail("artifact exceeds 32MiB"));
    }
    let desc = AccountInputDescriptor {
        schema_version: SCHEMA.into(),
        path: FILE.into(),
        content_hash: format!("{:x}", Sha256::digest(&bytes)),
        byte_count: bytes.len() as u64,
        event_count: pack.funding.len() + pack.marks.len(),
        start_ms: pack.start_ms,
        end_exclusive_ms: pack.end_exclusive_ms,
        mark_interval: pack.mark_interval.clone(),
    };
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(root.join(FILE))
        .map_err(|e| fail(&e.to_string()))?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| fail(&e.to_string()))?;
    Ok(desc)
}

fn read_validated(
    root: &Path,
    desc: &AccountInputDescriptor,
    symbols: &[String],
) -> Result<Vec<u8>, String> {
    validate_descriptor(desc)?;
    let meta = std::fs::symlink_metadata(root).map_err(|e| fail(&e.to_string()))?;
    if !meta.is_dir() || meta.file_type().is_symlink() {
        return Err(fail("artifact root must be a real directory"));
    }
    let path = root.join(&desc.path);
    let meta = std::fs::symlink_metadata(&path).map_err(|e| fail(&e.to_string()))?;
    if !meta.is_file() || meta.file_type().is_symlink() {
        return Err(fail("artifact must be a regular file"));
    }
    let mut bytes = Vec::new();
    std::fs::File::open(&path)
        .map_err(|e| fail(&e.to_string()))?
        .take(MAX_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| fail(&e.to_string()))?;
    if bytes.len() as u64 != desc.byte_count
        || format!("{:x}", Sha256::digest(&bytes)) != desc.content_hash
    {
        return Err(fail("artifact hash/size mismatch"));
    }
    let pack: AccountInputPack =
        serde_json::from_slice(&bytes).map_err(|e| fail(&e.to_string()))?;
    validate_pack(&pack)?;
    if pack.symbols != symbols
        || pack.start_ms != desc.start_ms
        || pack.end_exclusive_ms != desc.end_exclusive_ms
        || pack.mark_interval != desc.mark_interval
        || pack.funding.len() + pack.marks.len() != desc.event_count
    {
        return Err(fail("artifact identity mismatch"));
    }
    Ok(bytes)
}

pub fn validate_artifact(
    root: &Path,
    desc: &AccountInputDescriptor,
    symbols: &[String],
) -> Result<(), String> {
    read_validated(root, desc, symbols).map(|_| ())
}

/// Load exactly the bytes whose size, hash, identity, coverage and time policy
/// were validated. Never validate one read and return data from a second read.
pub fn load_artifact(
    root: &Path,
    desc: &AccountInputDescriptor,
    symbols: &[String],
) -> Result<AccountInputPack, String> {
    let bytes = read_validated(root, desc, symbols)?;
    serde_json::from_slice(&bytes).map_err(|error| fail(&error.to_string()))
}

pub fn copy_artifact(
    source: &Path,
    target: &Path,
    desc: &AccountInputDescriptor,
    symbols: &[String],
) -> Result<(), String> {
    let bytes = read_validated(source, desc, symbols)?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(target.join(&desc.path))
        .map_err(|e| fail(&e.to_string()))?;
    file.write_all(&bytes)
        .and_then(|_| file.sync_all())
        .map_err(|e| fail(&e.to_string()))
}
