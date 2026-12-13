//! Futu OpenD cleartext Protobuf transport for historical market data.

use std::collections::BTreeSet;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use serde::Deserialize;

use super::broker::{connect, Bar, BarTime, Endpoint, History, MAX_FRAME_BYTES};
use super::{check_cancel, err};

const INIT: u32 = 1001;
const KEEP_ALIVE: u32 = 1004;
const HISTORY: u32 = 3103;

#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(super) struct Options {
    #[serde(flatten)]
    endpoint: Endpoint,
    market: Option<String>,
    symbol_map: std::collections::BTreeMap<String, String>,
    adjustment_policy: Option<String>,
}

pub(super) struct Client {
    socket: TcpStream,
    serial: u32,
    heartbeat: Duration,
    last_request: Instant,
    options: Options,
}

impl Client {
    pub(super) fn connect(options: Options) -> Result<Self, String> {
        let socket = connect(
            &options.endpoint,
            "FUTU",
            11111,
            "Futu OpenD",
            "ensure Futu OpenD is running",
        )?;
        let mut client = Self {
            socket,
            serial: 0,
            heartbeat: Duration::from_secs(10),
            last_request: Instant::now(),
            options,
        };
        let mut c2s = Vec::new();
        integer(&mut c2s, 1, 240);
        let name = format!(
            "lo2cin4bt-{}-{}",
            std::process::id(),
            client.socket.local_addr().map_err(err)?.port()
        );
        bytes(&mut c2s, 2, name.as_bytes());
        integer(&mut c2s, 3, 0);
        integer(&mut c2s, 4, u64::MAX); // PacketEncAlgo_None = -1 (int32 varint)
        let reply = client.request(INIT, &c2s)?;
        let data = response(&reply)?;
        let fields = Fields::read(data)?;
        fields.int(1)?;
        fields.int(2)?;
        fields.int(3)?;
        fields.bytes(4)?;
        client.heartbeat = Duration::from_secs(fields.int(5)?.clamp(1, 60));
        Ok(client)
    }

    fn request(&mut self, protocol: u32, fields: &[u8]) -> Result<Vec<u8>, String> {
        self.serial = self
            .serial
            .checked_add(1)
            .ok_or("Futu serial number overflow")?;
        let mut body = Vec::new();
        bytes(&mut body, 1, fields);
        write_frame(&mut self.socket, protocol, self.serial, &body)?;
        self.last_request = Instant::now();
        for _ in 0..32 {
            let (id, serial, body) = read_frame(&mut self.socket)?;
            if id == protocol && serial == self.serial {
                return Ok(body);
            }
            if id != 1003 {
                return Err(format!(
                    "Unexpected Futu OpenD response protocol {id}, serial {serial}"
                ));
            }
        }
        Err("Futu OpenD sent too many notifications before replying".into())
    }

    pub(super) fn history(
        &mut self,
        request: History<'_>,
        canceled: &dyn Fn() -> bool,
    ) -> Result<Vec<Bar>, String> {
        let timeframe = match (request.step, request.unit) {
            (1, "minute") => 1,
            (1, "day") => 2,
            (5, "minute") => 6,
            (15, "minute") => 7,
            (30, "minute") => 8,
            (1, "hour") => 9,
            _ => return Err("Unsupported Futu execution bar size".into()),
        };
        let (security, provider_code) = security(&self.options, request.symbol)?;
        let rehab = match request.basis {
            crate::engine_request::BarPriceBasisV1::Raw => 0,
            _ => 1,
        };
        if self
            .options
            .adjustment_policy
            .as_deref()
            .is_some_and(|policy| match policy {
                "raw" => rehab != 0,
                "forward" => rehab != 1,
                "split_dividend_adjusted" => {
                    request.basis != crate::engine_request::BarPriceBasisV1::SplitDividendAdjusted
                }
                "split_adjusted" => true,
                _ => true,
            })
            || request.basis == crate::engine_request::BarPriceBasisV1::SplitAdjusted
        {
            return Err("Futu supports raw or forward (split and dividend adjusted) prices; adjustment_policy must match bar_time.price_model".into());
        }
        let mut base = Vec::new();
        integer(&mut base, 1, rehab);
        integer(&mut base, 2, timeframe);
        bytes(&mut base, 3, &security);
        bytes(
            &mut base,
            4,
            request.start.date_naive().to_string().as_bytes(),
        );
        // OpenD's end date is inclusive. The ingress filters against the original exclusive bound.
        bytes(
            &mut base,
            5,
            request.end.date_naive().to_string().as_bytes(),
        );
        integer(&mut base, 6, 1000);
        let mut cursors = BTreeSet::new();
        let mut bars = Vec::new();
        let mut cursor = Vec::new();
        for _ in 0..10_000 {
            check_cancel(canceled)?;
            if self.last_request.elapsed() >= self.heartbeat {
                let mut heartbeat = Vec::new();
                integer(&mut heartbeat, 1, Utc::now().timestamp() as u64);
                response(&self.request(KEEP_ALIVE, &heartbeat)?)?;
            }
            let mut query = base.clone();
            if !cursor.is_empty() {
                bytes(&mut query, 8, &cursor);
            }
            let reply = self.request(HISTORY, &query)?;
            let page = Fields::read(response(&reply)?)?;
            let actual_security = Fields::read(page.bytes(1)?)?;
            let expected_security = Fields::read(&security)?;
            if actual_security.int(1)? != expected_security.int(1)?
                || actual_security.bytes(2)? != expected_security.bytes(2)?
            {
                return Err(format!(
                    "Futu OpenD returned a different security for {provider_code}"
                ));
            }
            for field in page.0.iter().filter(|field| field.0 == 2) {
                if let Some(bar) = parse_bar(field.1.as_bytes()?, request.unit == "day")? {
                    bars.push(bar);
                }
            }
            if bars.len() > super::broker::MAX_BARS {
                return Err("Futu historical response exceeds the row limit".into());
            }
            cursor = page
                .get(3)
                .map(Wire::as_bytes)
                .transpose()?
                .unwrap_or_default()
                .to_vec();
            if cursor.is_empty() {
                return Ok(bars);
            }
            if cursor.len() > 4096 || !cursors.insert(cursor.clone()) {
                return Err("Futu OpenD returned an oversized or repeated nextReqKey".into());
            }
        }
        Err("Futu OpenD history exceeded the pagination limit".into())
    }
}

fn security(options: &Options, symbol: &str) -> Result<(Vec<u8>, String), String> {
    let symbol = options
        .symbol_map
        .get(symbol)
        .map_or(symbol, String::as_str)
        .trim()
        .to_ascii_uppercase();
    let market = options
        .market
        .as_deref()
        .unwrap_or("US")
        .trim()
        .to_ascii_uppercase();
    let (market, code) = symbol.split_once('.').unwrap_or((&market, &symbol));
    let id = match market {
        "HK" => 1,
        "US" => 11,
        "SH" => 21,
        "SZ" => 22,
        "SG" => 31,
        "JP" => 41,
        "AU" => 51,
        "MY" => 61,
        "CA" => 71,
        _ => return Err(format!("Unsupported Futu market prefix: {market}")),
    };
    if code.is_empty()
        || code.len() > 64
        || !code
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
    {
        return Err(format!("Invalid Futu security code: {code}"));
    }
    let mut fields = Vec::new();
    integer(&mut fields, 1, id);
    bytes(&mut fields, 2, code.as_bytes());
    Ok((fields, format!("{market}.{code}")))
}

fn parse_bar(input: &[u8], daily: bool) -> Result<Option<Bar>, String> {
    let fields = Fields::read(input)?;
    if fields.int(2)? != 0 {
        return Ok(None);
    }
    let time = std::str::from_utf8(fields.bytes(1)?).map_err(err)?;
    let time = if daily {
        let date = time.get(..10).ok_or("Invalid Futu session label")?;
        BarTime::Session(NaiveDate::parse_from_str(date, "%Y-%m-%d").map_err(err)?)
    } else if let Some(timestamp) = fields.get(13) {
        let timestamp = timestamp.as_double()?;
        if !timestamp.is_finite() || timestamp.fract() != 0.0 || timestamp <= 0.0 {
            return Err("Invalid Futu bar timestamp".into());
        }
        BarTime::Instant(
            DateTime::from_timestamp(timestamp as i64, 0).ok_or("Futu bar timestamp overflow")?,
        )
    } else {
        BarTime::Local(NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S").map_err(err)?)
    };
    Ok(Some(Bar {
        time,
        open: fields.double(4)?,
        high: fields.double(3)?,
        low: fields.double(5)?,
        close: fields.double(6)?,
        volume: fields.int(8)? as i64 as f64,
    }))
}

fn response(body: &[u8]) -> Result<&[u8], String> {
    let fields = Fields::read(body)?;
    let ret = fields.int(1)? as i32;
    if ret != 0 {
        let message = fields
            .get(2)
            .map(Wire::as_bytes)
            .transpose()?
            .unwrap_or_default();
        return Err(format!("Futu OpenD API error {ret}: {}. Check OpenD login, market-data permissions and history quota.", String::from_utf8_lossy(message)));
    }
    fields.bytes(4)
}

fn write_frame(
    socket: &mut impl Write,
    protocol: u32,
    serial: u32,
    body: &[u8],
) -> Result<(), String> {
    let mut header = [0; 44];
    header[..2].copy_from_slice(b"FT");
    header[2..6].copy_from_slice(&protocol.to_le_bytes());
    header[8..12].copy_from_slice(&serial.to_le_bytes());
    header[12..16].copy_from_slice(&(body.len() as u32).to_le_bytes());
    header[16..36].copy_from_slice(&sha1(body));
    socket
        .write_all(&header)
        .and_then(|()| socket.write_all(body))
        .map_err(|error| format!("Futu OpenD write: {error}"))
}

fn read_frame(socket: &mut impl Read) -> Result<(u32, u32, Vec<u8>), String> {
    let mut header = [0; 44];
    socket
        .read_exact(&mut header)
        .map_err(|error| format!("Futu OpenD header: {error}"))?;
    let integer = |offset| u32::from_le_bytes(header[offset..offset + 4].try_into().unwrap());
    let size = integer(12) as usize;
    if &header[..2] != b"FT" || header[6..8] != [0, 0] || size == 0 || size > MAX_FRAME_BYTES {
        return Err("Malformed Futu OpenD frame header".into());
    }
    let mut body = vec![0; size];
    socket
        .read_exact(&mut body)
        .map_err(|error| format!("Futu OpenD body: {error}"))?;
    if header[16..36] != sha1(&body) {
        return Err(
            "Malformed Futu OpenD frame: SHA-1 mismatch (check OpenD packet encryption settings)"
                .into(),
        );
    }
    Ok((integer(2), integer(8), body))
}

fn sha1(data: &[u8]) -> [u8; 20] {
    const SEED: [u32; 5] = [0x67452301, 0xefcdab89, 0x98badcfe, 0x10325476, 0xc3d2e1f0];
    let mut hash = SEED;
    let blocks = data.chunks_exact(64);
    let remaining = blocks.remainder();
    let mut last = [0u8; 128];
    last[..remaining.len()].copy_from_slice(remaining);
    last[remaining.len()] = 0x80;
    let last_len = if remaining.len() < 56 { 64 } else { 128 };
    last[last_len - 8..last_len].copy_from_slice(&(data.len() as u64 * 8).to_be_bytes());
    for block in blocks.chain(last[..last_len].chunks_exact(64)) {
        let mut words = [0u32; 80];
        for (word, chunk) in words.iter_mut().zip(block.chunks_exact(4)) {
            *word = u32::from_be_bytes(chunk.try_into().unwrap());
        }
        for i in 16..80 {
            words[i] = (words[i - 3] ^ words[i - 8] ^ words[i - 14] ^ words[i - 16]).rotate_left(1);
        }
        let [mut a, mut b, mut c, mut d, mut e] = hash;
        for (i, word) in words.into_iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | (!b & d), 0x5a827999),
                20..=39 => (b ^ c ^ d, 0x6ed9eba1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8f1bbcdc),
                _ => (b ^ c ^ d, 0xca62c1d6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            [a, b, c, d, e] = [temp, a, b.rotate_left(30), c, d];
        }
        for (state, word) in hash.iter_mut().zip([a, b, c, d, e]) {
            *state = state.wrapping_add(word);
        }
    }
    let mut digest = [0; 20];
    for (bytes, word) in digest.chunks_exact_mut(4).zip(hash) {
        bytes.copy_from_slice(&word.to_be_bytes());
    }
    digest
}

fn varint(output: &mut Vec<u8>, mut n: u64) {
    while n >= 128 {
        output.push((n as u8) | 0x80);
        n >>= 7;
    }
    output.push(n as u8);
}

fn integer(output: &mut Vec<u8>, field: u64, n: u64) {
    varint(output, field << 3);
    varint(output, n);
}

fn bytes(output: &mut Vec<u8>, field: u64, data: &[u8]) {
    varint(output, (field << 3) | 2);
    varint(output, data.len() as u64);
    output.extend_from_slice(data);
}

fn take_varint(input: &mut &[u8]) -> Result<u64, String> {
    let mut result = 0u64;
    for shift in (0..64).step_by(7) {
        let byte = take(input, 1)?[0];
        if shift == 63 && byte > 1 {
            break;
        }
        result |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Ok(result);
        }
    }
    Err("Malformed Futu Protobuf varint".into())
}

fn take<'a>(input: &mut &'a [u8], n: usize) -> Result<&'a [u8], String> {
    let (part, rest) = input
        .split_at_checked(n)
        .ok_or("Truncated Futu Protobuf field")?;
    *input = rest;
    Ok(part)
}

#[derive(Clone, Copy)]
enum Wire<'a> {
    Int(u64),
    Bytes(&'a [u8]),
    Double(f64),
    Fixed32,
}

impl<'a> Wire<'a> {
    fn as_bytes(self) -> Result<&'a [u8], String> {
        match self {
            Self::Bytes(data) => Ok(data),
            _ => Err("Futu Protobuf field must be length-delimited".into()),
        }
    }

    fn as_double(self) -> Result<f64, String> {
        match self {
            Self::Double(value) => Ok(value),
            _ => Err("Futu Protobuf field must be fixed64".into()),
        }
    }
}

struct Fields<'a>(Vec<(u64, Wire<'a>)>);

impl<'a> Fields<'a> {
    fn read(mut input: &'a [u8]) -> Result<Self, String> {
        let mut fields = Vec::new();
        while !input.is_empty() {
            let tag = take_varint(&mut input)?;
            let field = tag >> 3;
            if !(1..1 << 29).contains(&field) || fields.len() >= 16_384 {
                return Err("Invalid Futu Protobuf field number or count".into());
            }
            let value = match tag & 7 {
                0 => Wire::Int(take_varint(&mut input)?),
                1 => Wire::Double(f64::from_le_bytes(take(&mut input, 8)?.try_into().unwrap())),
                2 => {
                    let n = usize::try_from(take_varint(&mut input)?).map_err(err)?;
                    Wire::Bytes(take(&mut input, n)?)
                }
                5 => {
                    take(&mut input, 4)?;
                    Wire::Fixed32
                }
                _ => return Err("Unsupported Futu Protobuf wire type".into()),
            };
            fields.push((field, value));
        }
        Ok(Self(fields))
    }

    fn get(&self, id: u64) -> Option<Wire<'a>> {
        self.0
            .iter()
            .rev()
            .find(|field| field.0 == id)
            .map(|field| field.1)
    }

    fn required(&self, id: u64) -> Result<Wire<'a>, String> {
        self.get(id)
            .ok_or_else(|| format!("Missing Futu Protobuf field {id}"))
    }

    fn int(&self, id: u64) -> Result<u64, String> {
        match self.required(id)? {
            Wire::Int(value) => Ok(value),
            _ => Err(format!("Futu Protobuf field {id} must be a varint")),
        }
    }

    fn bytes(&self, id: u64) -> Result<&'a [u8], String> {
        self.required(id)?.as_bytes()
    }

    fn double(&self, id: u64) -> Result<f64, String> {
        self.required(id)?.as_double()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::desktop_runner::market_data_ingress::broker::tests::{
        accept, backtest, listen, BARS,
    };

    fn reply(socket: &mut TcpStream, protocol: u32, serial: u32, data: &[u8]) {
        let mut response = vec![8, 0]; // retType = OK
        bytes(&mut response, 4, data);
        write_frame(socket, protocol, serial, &response).unwrap();
    }

    fn hello(socket: &mut TcpStream) {
        let (protocol, serial, query) = read_frame(socket).unwrap();
        assert_eq!((protocol, serial), (1001, 1));
        let bind = Fields::read(&query).unwrap();
        let request = Fields::read(bind.bytes(1).unwrap()).unwrap();
        assert_eq!(request.int(1).unwrap(), 240);
        assert!(request.bytes(2).unwrap().starts_with(b"lo2cin4bt-"));
        assert_eq!(request.int(4).unwrap(), u64::MAX);
        let data = [8, 240, 1, 16, 1, 24, 2, 34, 0, 40, 10];
        reply(socket, protocol, serial, &data);
    }

    #[test]
    fn g07_broker_futu_native() {
        mock_tcp_reports_refused_api_error_and_bad_checksum();
        let listener = listen();
        let port = listener.local_addr().unwrap().port();
        std::thread::scope(|scope| {
            let server = scope.spawn(|| {
                let mut socket = accept(listener);
                hello(&mut socket);
                let security = b"\x08\x0b\x12\x03QQQ";
                for (index, page) in [&BARS[..5], &BARS[5..], &BARS].into_iter().enumerate() {
                    let (protocol, serial, query) = read_frame(&mut socket).unwrap();
                    assert_eq!((protocol, serial), (3103, index as u32 + 2));
                    let wrapper = Fields::read(&query).unwrap();
                    let fields = Fields::read(wrapper.bytes(1).unwrap()).unwrap();
                    assert_eq!(fields.int(1).unwrap(), 0); // Typed raw price basis
                    assert_eq!(fields.int(2).unwrap(), 2); // KLType_Day
                    assert_eq!(fields.bytes(3).unwrap(), security);
                    assert_eq!(fields.bytes(4).unwrap(), b"2024-01-02");
                    assert_eq!(fields.bytes(5).unwrap(), b"2024-01-13");
                    assert_eq!(fields.int(6).unwrap(), 1000);
                    assert_eq!(
                        fields.get(8).and_then(|wire| wire.as_bytes().ok()),
                        (index == 1).then_some(b"next".as_slice())
                    );
                    let mut page_fields = Vec::new();
                    bytes(&mut page_fields, 1, security);
                    for &(date, close) in page {
                        let mut bar = Vec::new();
                        bytes(&mut bar, 1, format!("{date} 00:00:00").as_bytes());
                        bar.extend_from_slice(&[16, 0]);
                        for (tag, price) in [
                            (25, close + 1.0),
                            (33, close),
                            (41, close - 1.0),
                            (49, close),
                        ] {
                            bar.push(tag);
                            bar.extend_from_slice(&price.to_le_bytes());
                        }
                        bar.extend_from_slice(&[64, 100]);
                        bytes(&mut page_fields, 2, &bar);
                    }
                    if index == 0 {
                        bytes(&mut page_fields, 3, b"next");
                    }
                    reply(&mut socket, protocol, serial, &page_fields);
                }
            });
            backtest("futu", port, true);
            server.join().unwrap();
        });
    }

    fn options(port: u16) -> Options {
        serde_json::from_value(serde_json::json!({"host":"127.0.0.1","port":port})).unwrap()
    }

    fn mock_tcp_reports_refused_api_error_and_bad_checksum() {
        let listener = listen();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let error = Client::connect(options(port)).err().unwrap();
        assert!(
            error.contains("Cannot connect to Futu OpenD")
                && error.contains("ensure Futu OpenD is running"),
            "{error}"
        );
        for malformed in [false, true] {
            let listener = listen();
            let port = listener.local_addr().unwrap().port();
            let server = std::thread::spawn(move || {
                let mut socket = accept(listener);
                let (protocol, serial, _) = read_frame(&mut socket).unwrap();
                let mut body = vec![8, 1];
                bytes(&mut body, 2, b"history quota exceeded");
                let mut frame = Vec::new();
                write_frame(&mut frame, protocol, serial, &body).unwrap();
                if malformed {
                    frame[16] ^= 1;
                }
                socket.write_all(&frame).unwrap();
            });
            let error = Client::connect(options(port)).err().unwrap();
            assert!(
                error.contains(if malformed {
                    "SHA-1 mismatch"
                } else {
                    "history quota exceeded"
                }),
                "{error}"
            );
            server.join().unwrap();
        }
    }

    #[test]
    fn sha1_matches_rfc3174_vectors_and_market_codes() {
        let hex = |data: &[u8]| {
            sha1(data)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        };
        assert_eq!(hex(b""), "da39a3ee5e6b4b0d3255bfef95601890afd80709");
        assert_eq!(hex(b"abc"), "a9993e364706816aba3e25717850c26c9cd0d89d");
        assert_eq!(
            hex(b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
        for (symbol, market, code) in [
            ("hk.00700", 1, "00700"),
            ("SPY", 11, "SPY"),
            ("SH.600519", 21, "600519"),
        ] {
            let (encoded, _) = security(&Options::default(), symbol).unwrap();
            let fields = Fields::read(&encoded).unwrap();
            assert_eq!(fields.int(1).unwrap(), market);
            assert_eq!(fields.bytes(2).unwrap(), code.as_bytes());
        }
    }
}
