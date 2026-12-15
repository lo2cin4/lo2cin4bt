//! Downloads for indexed results that have no pre-rendered response.
use std::io::Write;
use std::path::Path;

use bytes::Bytes;
use hyper::{header, StatusCode};
use serde_json::Value;

use super::{count, detail_index, is_hash, shared, storage_page, Source};
use crate::gateway::GatewayResponse;
use crate::read_side::native_response;

const LIMIT: usize = 64 * 1024 * 1024;

pub(in crate::read_side) fn download(
    root: &Path,
    run: &str,
    candidate: &str,
    raw: bool,
) -> Option<GatewayResponse> {
    let mut source = Source::open(root, run)?;
    let native = source.candidate_path(candidate, &["cash_performance.v1", "perpetual_backtest_result.v1"]);
    let (data, media, suffix) = if !raw && native.is_some() {
        (native_csv(&mut source, candidate)?, "text/csv; charset=utf-8", "csv")
    } else if raw {
        let index = detail_index(&mut source, candidate)?;
        let path = source.candidate_path(
            candidate,
            &["backtest_detail_bundle_json", "backtest_detail_index"],
        )?;
        let mut archive = Archive::default();
        archive.add("backtest_detail.index.json", &source.artifact_bytes(&path)?)?;
        for (name, key) in [
            ("shared", "shared_series_refs"),
            ("sections", "section_refs"),
        ] {
            let refs = index[key].as_object()?;
            for (field, child) in refs {
                archive.collect(&mut source, name, field, child)?;
            }
        }
        (archive.finish()?, "application/zip", "detail.bundle.zip")
    } else {
        let index = detail_index(&mut source, candidate)?;
        let curve = &index["section_refs"]["equity_series"];
        (
            equity_csv(&mut source, candidate, curve)?,
            "text/csv; charset=utf-8",
            "csv",
        )
    };
    if !source.current() {
        return None;
    }
    let filename = candidate.replace(':', "_");
    let mut response = native_response(StatusCode::OK, Bytes::from(data));
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(media),
    );
    headers.insert(
        header::CONTENT_DISPOSITION,
        format!("attachment; filename=\"{filename}.{suffix}\"")
            .parse()
            .ok()?,
    );
    Some(response)
}

const CSV_HEADER: &[u8] = b"\xef\xbb\xbfTime,Equity_value,Backtest_id\r\n";

// Native accounts publish the full curve in a candidate-owned metrics series.
// Resolve the committed reference before any display sampling.
fn native_csv(source: &mut Source<'_>, candidate: &str) -> Option<Vec<u8>> {
    let index = source.metrics_index()?;
    let mut series = index["series"].as_array()?.iter().filter(|s| s["backtest_id"] == candidate);
    let curve = shared(source, &series.next()?["data_ref"], "chart_xy")?;
    let times = curve["x"].as_array()?;
    let values = curve["y"].as_array()?;
    if series.next().is_some() || times.is_empty() || times.len() != values.len() {
        return None;
    }
    let mut bytes = CSV_HEADER.to_vec();
    for (time, value) in times.iter().zip(values) {
        observation(&mut bytes, candidate, time, value)?;
    }
    Some(bytes)
}

fn observation(bytes: &mut Vec<u8>, candidate: &str, time: &Value, value: &Value) -> Option<()> {
    let time = time.as_str()?;
    if !time.starts_with(|c: char| c.is_ascii_digit()) || time.contains([',', '"', '\r', '\n']) {
        return None;
    }
    write!(bytes, "{time},{},{candidate}\r\n", value.as_number()?).ok()?;
    (bytes.len() <= LIMIT).then_some(())
}

// Export every committed equity observation. The initial chart sample may omit points.
fn equity_csv(source: &mut Source<'_>, candidate: &str, curve: &Value) -> Option<Vec<u8>> {
    let total = count(curve, "row_count")?;
    let size = count(curve, "page_size")?;
    if total == 0
        || !(1..=500).contains(&size)
        || curve["page_refs"].as_object()?.len() != total.div_ceil(size)
    {
        return None;
    }
    let mut bytes = CSV_HEADER.to_vec();
    for page in 0..total.div_ceil(size) {
        let rows = storage_page(source, "equity_series", curve, page + 1)?;
        if rows.len() != (total - page * size).min(size) {
            return None;
        }
        for row in rows {
            observation(&mut bytes, candidate, &row["time"], &row["value"])?;
        }
    }
    Some(bytes)
}

// Deterministic ZIP32 with stored members. Only generated ASCII names are accepted.
#[derive(Default)]
struct Archive {
    data: Vec<u8>,
    directory: Vec<u8>,
    entries: u16,
}

impl Archive {
    fn collect(
        &mut self,
        source: &mut Source<'_>,
        prefix: &str,
        field: &str,
        value: &Value,
    ) -> Option<()> {
        if field.is_empty()
            || field.len() + prefix.len() > 512
            || !field
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        {
            return None;
        }
        let label = format!("{prefix}-{field}");
        if let Some(id) = value.get("series_id") {
            let id = id.as_str().filter(|id| is_hash(id))?;
            let path = source.chart("shared_series").join(format!("{id}.json"));
            shared(source, value, value["kind"].as_str()?)?;
            self.add(
                &format!("sections/{label}-{id}.json"),
                &source.artifact_bytes(&path)?,
            )?;
        } else if let Some(fields) = value.as_object() {
            for (key, child) in fields {
                self.collect(source, &label, key, child)?;
            }
        }
        Some(())
    }

    fn add(&mut self, name: &str, bytes: &[u8]) -> Option<()> {
        if self.data.len() + self.directory.len() + 76 + 2 * name.len() + bytes.len() + 22 > LIMIT {
            return None;
        }
        self.entries = self.entries.checked_add(1)?;
        let offset = u32::try_from(self.data.len()).ok()?.to_le_bytes();
        let size = u32::try_from(bytes.len()).ok()?.to_le_bytes();
        let length = u16::try_from(name.len()).ok()?.to_le_bytes();
        let mut crc = !0u32;
        for &byte in bytes {
            crc ^= u32::from(byte);
            for _ in 0..8 {
                crc = (crc >> 1) ^ ((crc & 1) * 0xedb88320);
            }
        }
        self.data.extend_from_slice(b"PK\x03\x04");
        self.directory.extend_from_slice(b"PK\x01\x02\x14\x00");
        for header in [&mut self.data, &mut self.directory] {
            // Version, flags, storage method, time, 1980-01-01, CRC, sizes, name and extra lengths.
            header.extend_from_slice(&[20, 0, 0, 0, 0, 0, 0, 0, 33, 0]);
            header.extend_from_slice(&(!crc).to_le_bytes());
            header.extend_from_slice(&size);
            header.extend_from_slice(&size);
            header.extend_from_slice(&length);
            header.extend_from_slice(&[0; 2]);
        }
        self.data.extend_from_slice(name.as_bytes());
        self.data.extend_from_slice(bytes);
        self.directory.extend_from_slice(&[0; 10]);
        self.directory.extend_from_slice(&offset);
        self.directory.extend_from_slice(name.as_bytes());
        Some(())
    }

    fn finish(mut self) -> Option<Vec<u8>> {
        let start = u32::try_from(self.data.len()).ok()?;
        let size = u32::try_from(self.directory.len()).ok()?;
        self.data.append(&mut self.directory);
        self.data.extend_from_slice(b"PK\x05\x06\0\0\0\0");
        self.data.extend_from_slice(&self.entries.to_le_bytes());
        self.data.extend_from_slice(&self.entries.to_le_bytes());
        self.data.extend_from_slice(&size.to_le_bytes());
        self.data.extend_from_slice(&start.to_le_bytes());
        self.data.extend_from_slice(&[0; 2]);
        Some(self.data)
    }
}
