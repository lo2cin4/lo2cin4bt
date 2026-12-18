//! Persist Yahoo quotes separately from the decision prices they produce.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray, TimestampNanosecondArray,
};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};

use super::{err, plan_path, CashPlan};
use crate::binance_market_data_ingress::float_to_atoms;
use crate::file_market_data_ingress::CanonicalExecutionRow;
use crate::market_data_kernel::{
    cash_v3_price_matches_parent, exact_fractional_sixtyfourth_atoms, TableSpec,
};
use crate::yahoo_market_data_ingress::{YahooBar, YahooChartPayload, YahooChartWindow};

struct Rows {
    spec: TableSpec,
    writer: parquet::arrow::ArrowWriter<std::fs::File>,
    count: usize,
}

impl Rows {
    fn new(spec: &TableSpec, root: &Path) -> Result<Self, String> {
        let fields = spec
            .ordered_fields
            .iter()
            .map(|field| {
                let kind = match field.arrow_type.as_str() {
                    "utf8" => DataType::Utf8,
                    "int64" => DataType::Int64,
                    "float64" => DataType::Float64,
                    "timestamp_ns_utc" => {
                        DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into()))
                    }
                    _ => return Err("Unsupported sidecar field"),
                };
                Ok(Field::new(&field.name, kind, field.nullable))
            })
            .collect::<Result<Vec<_>, _>>()?;
        let schema = Arc::new(Schema::new(fields));
        let file = std::fs::File::create_new(plan_path(root, &spec.path)?).map_err(err)?;
        let writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).map_err(err)?;
        Ok(Self {
            spec: spec.clone(),
            writer,
            count: 0,
        })
    }

    fn append(&mut self, rows: &[Value]) -> Result<(), String> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut fields = Vec::with_capacity(self.spec.ordered_fields.len());
        let mut arrays = Vec::<ArrayRef>::with_capacity(fields.capacity());
        for field in &self.spec.ordered_fields {
            let values = rows.iter().map(|row| &row[&field.name]);
            let array: ArrayRef = match field.arrow_type.as_str() {
                "utf8" => Arc::new(StringArray::from_iter(values.map(Value::as_str))),
                "int64" => Arc::new(Int64Array::from_iter(values.map(Value::as_i64))),
                "float64" => Arc::new(Float64Array::from_iter(values.map(Value::as_f64))),
                "timestamp_ns_utc" => Arc::new(
                    TimestampNanosecondArray::from_iter(values.map(Value::as_i64))
                        .with_timezone("UTC"),
                ),
                _ => return Err("Unsupported sidecar field".into()),
            };
            fields.push(Field::new(
                &field.name,
                array.data_type().clone(),
                field.nullable,
            ));
            arrays.push(array);
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).map_err(err)?;
        self.writer.write(&batch).map_err(err)?;
        self.count += rows.len();
        Ok(())
    }

    fn finish(self) -> Result<usize, String> {
        self.writer.close().map_err(err)?;
        Ok(self.count)
    }
}

pub(super) struct StockEvidence<'a> {
    cash: Rows,
    stock: Rows,
    plan: &'a CashPlan,
    asof: String,
    execution_end: DateTime<Utc>,
    pub(super) required: YahooChartWindow,
    pub(super) historical: bool,
    deferred: bool,
    parents: Vec<Value>,
    tails: Vec<Value>,
}

impl<'a> StockEvidence<'a> {
    pub(super) fn new(
        cash: &TableSpec,
        stock: &TableSpec,
        plan: &'a CashPlan,
        ingress: &Path,
        execution: &YahooChartWindow,
    ) -> Result<Self, String> {
        let policy = &plan.capability["stock_price_basis_policy"];
        if policy["provider_quote_basis"] != "provider_split_adjusted"
            || !matches!(
                policy["schema_version"].as_str(),
                Some("stock_price_basis_authoring.v1" | "stock_price_basis_authoring.v2")
            )
            || plan.instrument_terms.as_array().is_none()
        {
            return Err("Yahoo cash requires provider split-adjusted source terms".into());
        }
        let date = crate::cash_quantity_contract::stock_basis_date(
            policy.as_object().ok_or("Missing stock basis policy")?,
        )
        .map_err(err)?;
        let now = Utc::now();
        let (asof, end_exclusive) = if let Some(date) = date {
            let end = date
                .succ_opt()
                .ok_or("Invalid basis_asof_date")?
                .and_time(chrono::NaiveTime::MIN)
                .and_utc();
            if end < execution.end_exclusive {
                return Err(format!(
                    "basis_asof {date} precedes score_end (execution end_exclusive {})",
                    execution.end_exclusive
                ));
            }
            if date > now.date_naive() || execution.end_exclusive.time() != chrono::NaiveTime::MIN {
                return Err("historical_cutoff requires a non-future basis_asof_date and daily execution end".into());
            }
            (date.to_string(), end)
        } else {
            if execution.end_exclusive >= now {
                return Err(
                    "Yahoo stock basis tail requires financial end before retrieval".into(),
                );
            }
            (now.to_rfc3339(), now)
        };
        Ok(Self {
            cash: Rows::new(cash, ingress)?,
            stock: Rows::new(stock, ingress)?,
            plan,
            asof,
            execution_end: execution.end_exclusive,
            required: YahooChartWindow {
                start: execution.start,
                end_exclusive,
            },
            historical: date.is_some(),
            deferred: policy["execution_transform"] == "restore_historical_share_units",
            parents: Vec::new(),
            tails: Vec::new(),
        })
    }

    pub(super) fn receipt(&mut self, receipt: Value, tail: bool) {
        if tail {
            self.tails.push(receipt);
        } else {
            self.parents.push(receipt);
        }
    }

    pub(super) fn append_parent(
        &mut self,
        data: &YahooChartPayload,
        source_rows: &[CanonicalExecutionRow],
        sha: &str,
    ) -> Result<(), String> {
        let symbol = &data.meta.symbol;
        let capability = &self.plan.capability;
        let terms = self
            .plan
            .instrument_terms
            .as_array()
            .unwrap()
            .iter()
            .find(|terms| terms["symbol"].as_str() == Some(symbol))
            .ok_or("Missing Yahoo cash instrument terms")?;
        validate_currency(data, &terms["settlement_currency"])?;
        if terms["settlement_currency"] != capability["base_currency"] {
            return Err("Yahoo instrument terms differ from the base currency".into());
        }
        self.append_stock(data, Some(source_rows), sha)?;
        let scale = |field: &str| {
            capability[field]
                .as_i64()
                .filter(|scale| (0..=18).contains(scale))
                .ok_or_else(|| format!("Invalid Yahoo cash {field}"))
        };
        let increment = |field: &str| {
            capability[field]
                .as_i64()
                .filter(|increment| *increment > 0)
                .ok_or_else(|| format!("Invalid Yahoo cash {field}"))
        };
        let price_scale = scale("price_scale")?;
        let price_increment = increment("price_increment")?;
        let quantity_scale = scale("quantity_scale")?;
        let quantity_increment = increment("quantity_increment")?;
        let raw = &capability["raw_price_source"]["source_identity"];
        let mut previous = None;
        for batch in source_rows.chunks(8192) {
            let mut cash_rows = Vec::with_capacity(batch.len());
            for row in batch {
                let prior: &CanonicalExecutionRow = previous.unwrap_or(row);
                let capacity = if self.deferred {
                    "native_share_units_pending".into()
                } else if previous.is_none() {
                    "0".into()
                } else {
                    float_to_atoms(
                        prior.volume,
                        quantity_scale as usize,
                        quantity_increment.into(),
                        false,
                    )?
                };
                let open = quote(row.open, price_scale, price_increment, self.deferred)?;
                let close = quote(row.close, price_scale, price_increment, self.deferred)?;
                cash_rows.push(json!({
                    "source_row_id":row.source_row_id,"stream_id":row.stream_id,"symbol":symbol,"instrument_id":terms["instrument_id"],
                    "event_timestamp":row.event_ns,"available_timestamp":row.available_ns,"session_label":row.session_label,
                    "open_price_atoms":open.atoms,"close_price_atoms":close.atoms,
                    "open_source_f64_bits":open.bits,"close_source_f64_bits":close.bits,
                    "open_source_precision":open.precision,"close_source_precision":close.precision,
                    "open_normalization_method":open.method,"close_normalization_method":close.method,
                    "price_scale":price_scale,"price_increment":price_increment,"raw_price_source_identity":raw,
                    "price_basis":"raw_tradable","corporate_action_status":terms["corporate_action_status"],
                    "capacity_atoms":capacity,"quantity_scale":quantity_scale,"quantity_increment":quantity_increment,
                    "capacity_completed_at":prior.event_ns,"capacity_source_row_id":prior.source_row_id,"capacity_source_identity":raw,
                    "settlement_currency":terms["settlement_currency"],"currency_source_identity":capability["settlement_currency_source"]["source_identity"],
                    "money_scale":capability["money_scale"],"money_increment":capability["money_increment"],
                }));
                previous = Some(row);
            }
            self.cash.append(&cash_rows)?;
        }
        Ok(())
    }

    pub(super) fn append_tail(
        &mut self,
        data: &YahooChartPayload,
        sha: &str,
    ) -> Result<(), String> {
        validate_currency(data, &self.plan.capability["base_currency"])?;
        self.append_stock(data, None, sha)
    }

    fn append_stock(
        &mut self,
        data: &YahooChartPayload,
        parents: Option<&[CanonicalExecutionRow]>,
        sha: &str,
    ) -> Result<(), String> {
        let symbol = &data.meta.symbol;
        let parents = parents.map(|rows| {
            rows.iter()
                .map(|row| (row.session_label.as_str(), row))
                .collect::<BTreeMap<_, _>>()
        });
        let dividends = data
            .dividends
            .iter()
            .map(|event| (event.timestamp.date_naive(), event.amount))
            .collect::<BTreeMap<_, _>>();
        let splits = data
            .splits
            .iter()
            .map(|event| (event.timestamp.date_naive(), event.ratio))
            .collect::<BTreeMap<_, _>>();
        let labels: BTreeSet<_> = data
            .bars
            .iter()
            .map(|bar| bar.timestamp.date_naive())
            .collect();
        if dividends.len() != data.dividends.len()
            || splits.len() != data.splits.len()
            || dividends.keys().chain(splits.keys()).any(|date| {
                !labels.contains(date)
                    || parents.as_ref().is_some_and(|rows| {
                        // An older instrument may have validated actions before
                        // the first common bar. Those discarded rows have no
                        // execution parent and cannot affect later share units.
                        let label = date.to_string();
                        *date < self.execution_end.date_naive()
                            && rows.first_key_value().is_none_or(|(first, _)| label.as_str() >= *first)
                            && !rows.contains_key(label.as_str())
                    })
            })
        {
            return Err("Yahoo stock actions do not identify unique provider sessions".into());
        }
        for batch in data.bars.chunks(8192) {
            let rows = batch.iter().filter_map(|bar| {
                let date = bar.timestamp.date_naive();
                let label = date.to_string();
                let (id, scope) = if let Some(parents) = parents.as_ref().filter(|_| bar.timestamp < self.execution_end) {
                    (parents.get(label.as_str())?.source_row_id.clone(), "execution_parent")
                } else {
                    (format!("stock-basis-tail:{sha}:{symbol}:{label}"), "basis_tail")
                };
                let YahooBar { open, high, low, close, volume, adj_close, .. } = bar;
                Some(json!({"source_row_id":id,"symbol":symbol,"session_label":label,"evidence_scope":scope,
                    "source_basis":"provider_split_adjusted","quote_open":open,"quote_high":high,"quote_low":low,
                    "quote_close":close,"quote_volume":volume,"adj_close":adj_close,
                    "dividends":dividends.get(&date).copied().unwrap_or(0.0),"stock_splits":splits.get(&date).copied().unwrap_or(0.0),
                    "basis_asof":self.asof,"source_input_sha256":sha}))
            }).collect::<Vec<_>>();
            self.stock.append(&rows)?;
        }
        Ok(())
    }

    pub(super) fn finish(self, timezone: &str) -> Result<(usize, usize, Value), String> {
        let mut policy = self.plan.capability["stock_price_basis_policy"].clone();
        let fields = policy.as_object_mut().ok_or("Missing stock basis policy")?;
        fields.remove("basis_asof_date");
        let mode = fields
            .remove("basis_asof_policy")
            .ok_or("Missing basis_asof_policy")?;
        policy["schema_version"] = json!(if self.deferred {
            "stock_price_basis_policy.v3"
        } else {
            "stock_price_basis_policy.v2"
        });
        let retrieved = self
            .tails
            .last()
            .or_else(|| self.parents.last())
            .ok_or("Missing Yahoo acquisition receipt")?;
        let last = self
            .execution_end
            .date_naive()
            .pred_opt()
            .ok_or("Invalid score_end")?
            .to_string();
        let score_end = self.plan.score_end.as_deref().unwrap_or(&last);
        policy["basis_asof"] = json!(self.asof);
        policy["source_cache_units"] = json!(self.parents);
        policy["basis_tail"] = json!({
            "basis_asof_policy":mode, "receipts":self.tails,
            "history_start":self.required.start.to_rfc3339(), "score_end":score_end,
            "end_exclusive":self.execution_end.to_rfc3339(),
            "required_end_exclusive":self.required.end_exclusive.to_rfc3339(),
            "retrieved_at_utc":retrieved["retrieved_at_utc"], "timezone":timezone,
            "engine_version":env!("CARGO_PKG_VERSION"),
            "contract_sha256":crate::market_data_kernel::stock_receipts::contract_sha256(),
        });
        Ok((self.cash.finish()?, self.stock.finish()?, policy))
    }
}

fn validate_currency(data: &YahooChartPayload, expected: &Value) -> Result<(), String> {
    if data
        .meta
        .currency
        .as_deref()
        .is_none_or(|currency| expected.as_str() != Some(currency))
    {
        return Err(format!(
            "Yahoo settlement currency differs for {}",
            data.meta.symbol
        ));
    }
    Ok(())
}

struct Quote {
    atoms: String,
    bits: String,
    precision: &'static str,
    method: &'static str,
}

fn quote(price: f64, scale: i64, increment: i64, defer: bool) -> Result<Quote, String> {
    let bits = format!("{:016x}", price.to_bits());
    if defer {
        return Ok(Quote {
            atoms: "native_share_units_pending".into(),
            bits,
            precision: "provider_float64_original",
            method: "deferred_native_share_unit_restoration",
        });
    }
    let binary32 = (price as f32 as f64).to_bits() == price.to_bits();
    let (atoms, precision, method) =
        if let Ok(atoms) = float_to_atoms(price, scale as usize, increment.into(), true) {
            return Ok(Quote {
                atoms,
                bits,
                precision: if binary32 {
                    "binary32_widened_float64"
                } else {
                    "float64_exact_tick"
                },
                method: "exact_tick",
            });
        } else if let Some(atoms) = exact_fractional_sixtyfourth_atoms(price, scale, increment) {
            (
                atoms,
                "exact_fractional_sixtyfourth_float64",
                "nearest_tick_round_half_even_from_exact_sixtyfourth",
            )
        } else {
            let scaled = price * 10_f64.powi(scale as i32) / increment as f64;
            let atoms = (scaled.round() as i128)
                .checked_mul(increment.into())
                .ok_or("Yahoo price atoms overflow")?;
            (
                atoms,
                "binary32_widened_float64",
                "nearest_tick_within_half_binary32_ulp",
            )
        };
    if !cash_v3_price_matches_parent(atoms, &bits, precision, method, scale, increment, price) {
        return Err(format!(
            "Yahoo quote {price} cannot bind to the declared simulation tick"
        ));
    }
    Ok(Quote {
        atoms: atoms.to_string(),
        bits,
        precision,
        method,
    })
}
