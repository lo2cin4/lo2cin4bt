use super::{error, one, rows, storage_id, text, Page, Source, Table};
use serde_json::{json, Value};

const EVENTS: &str = "cash_financial_events.v1";
const SERIES: &str = "cash_valuation_series.v1";
const PROJECTION: &str = "cash_execution_projection.v1";
const LINEAGE: &str = "cash_fill_lineage.v1";

fn hash(record: &Value) -> Result<&str, String> {
    text(&record["content_hash"])?
        .strip_prefix("sha256:")
        .ok_or_else(|| "Invalid cash artifact digest".into())
}

pub(super) fn read(src: &Source, page: &Page) -> Result<Value, String> {
    let canonical = src.control("canonical_result_bundle_json")?;
    let owner = one(rows(&canonical["candidates"])?, |c| {
        c["strategy_id"] == src.candidate
    })?;
    let validation = &owner["run_validation"]["result_validation"];
    if canonical["artifact_type"] != "cash_spot_bundle"
        || canonical["validation"]["status"] != "valid"
        || validation["status"] != "valid"
        || !rows(&canonical["result_hashes"])?.contains(&validation["result_hash"])
    {
        return Err("Unvalidated cash candidate".into());
    }
    let matrix = src.workflow == "parameter_matrix";
    let control = src.control(if matrix {
        "cash_matrix_validation_json"
    } else {
        "cash_ledger_validation_json"
    })?;
    let ledger = if matrix {
        &control["candidates"][src.candidate]["ledger"]
    } else {
        &control
    };
    if control["status"] != "valid"
        || ledger["schema_version"] != "cash_ledger_validation.v1"
        || ledger["status"] != "valid"
        || ledger["run_id"] != src.run
        || ledger["candidate_id"] != src.candidate
        || ledger["performance_claims"] != false
        || ledger["source_bundle_id"] != owner["source_bundle_id"]
        || ledger["source_content_hash"] != owner["source_content_hash"]
    {
        return Err("Cash ledger identity mismatch".into());
    }
    let cash = Cash {
        src,
        owner,
        ledger,
        storage: storage_id(text(&owner["request_id"])?),
    };
    match src.section {
        "cash_valuation" => cash.valuation(page),
        "cash_financial_events" => cash.events(page),
        "cash_orders" | "cash_fills" | "cash_trade_cycles" if page.cursor.is_none() => {
            cash.projection(page)
        }
        _ => Err("Invalid cash section".into()),
    }
}

struct Cash<'a> {
    src: &'a Source<'a>,
    owner: &'a Value,
    ledger: &'a Value,
    storage: String,
}

impl Cash<'_> {
    fn ledger_record(&self, kind: &str) -> Result<&Value, String> {
        let record = self.src.record(kind)?;
        let reference = one(rows(&self.ledger["artifacts"])?, |r| {
            r["artifact_type"] == kind
        })?;
        if reference["path"] != record["relative_path"]
            || reference["sha256"] != hash(record)?
            || reference["row_count"] != record["row_count"]
        {
            return Err(format!("Cash ledger reference differs for {kind}"));
        }
        Ok(record)
    }

    fn table(&self, kind: &str) -> Result<(Table<'_>, Value), String> {
        let lookup = |role: &str| {
            if kind == SERIES {
                self.src.record(role)
            } else {
                self.ledger_record(role)
            }
        };
        let record = lookup(kind)?;
        let receipt = lookup(&kind.replace(".v1", "_manifest.v1"))?;
        let manifest = self.src.json(receipt)?;
        // Native table receipts use the request's storage ID, not the public run ID.
        if manifest["schema_version"] != kind
            || manifest["run_id"] != self.storage
            || manifest["candidate_id"] != self.src.candidate
            || manifest["artifact_file_sha256"] != hash(record)?
            || manifest["row_count"] != record["row_count"]
            || manifest["artifact_path"] != format!("{kind}.parquet")
            || !text(&record["relative_path"])?.ends_with(&format!("/{kind}.parquet"))
            || (kind != SERIES && manifest["input_key"] != self.owner["source_content_hash"])
            || (matches!(kind, PROJECTION | LINEAGE)
                && manifest["financial_artifact_sha256"] != hash(self.ledger_record(EVENTS)?)?)
        {
            return Err(format!("Cash manifest differs for {kind}"));
        }
        Ok((self.src.table(record)?, manifest))
    }

    fn valuation(&self, page: &Page) -> Result<Value, String> {
        let src = self.src;
        let summary = src.record("cash_valuation_result.v1")?;
        let mut body = src.json(summary)?;
        let receipt = src.json(src.record("cash_valuation_result_manifest.v1")?)?;
        let (table, manifest) = self.table(SERIES)?;
        let total = table.total;
        let mut artifact = body["artifacts"]["valuation_series"].take();
        let record = src.record(SERIES)?;
        if body["schema_version"] != "cash_valuation_result.v1"
            || receipt["schema_version"] != "cash_valuation_result_manifest.v1"
            || receipt["run_id"] != src.run
            || receipt["summary_sha256"] != summary["content_hash"]
            || receipt["summary_size_bytes"] != summary["size_bytes"]
            || receipt["valuation_series_sha256"] != artifact["sha256"]
            || receipt["valuation_series_manifest_sha256"] != artifact["manifest_sha256"]
            || artifact["schema_version"] != SERIES
            || artifact["sha256"] != hash(record)?
            || artifact["manifest_sha256"]
                != hash(src.record("cash_valuation_series_manifest.v1")?)?
            || artifact["row_count"].as_str() != Some(total.to_string().as_str())
            || body["observed_mark_count"] != artifact["row_count"]
            || manifest["observed_mark_count"] != total
            || body["expected_mark_count"].as_str() != Some(manifest["expected_mark_count"].to_string().as_str())
            || body["candidate_id"] != src.candidate
            || body["terminal_liquidation"] != false
            || body["performance_claims"] != false
            || body["total_return_status"] != "unavailable"
            || self.owner["table_paths"]["cash_valuation_series"] != record["relative_path"]
            || [
                "request_id",
                "request_hash",
                "source_bundle_id",
                "source_content_hash",
            ]
            .iter()
            .any(|&k| self.owner[k] != body[k])
            || [
                "candidate_id",
                "request_id",
                "request_hash",
                "source_bundle_id",
                "source_content_hash",
                "valuation_model_id",
                "series_complete",
            ]
            .iter()
            .any(|&k| manifest[k] != body[k] || receipt[k] != body[k])
        {
            return Err("Cash valuation result binding differs".into());
        }
        let mut values = Vec::new();
        table.scan(Some(page), |_, row| {
            let row = row.value()?;
            if row["currency"] != body["currency"] || !row["nav_atoms"].is_string() {
                return Err("Invalid cash valuation row".into());
            }
            values.push(row);
            Ok(())
        })?;
        artifact["relative_path"] = record["relative_path"].clone();
        body.as_object_mut().unwrap().remove("artifacts");
        body.as_object_mut().unwrap().remove("result_type");
        body["status"] = body["nav_status"].clone();
        body["schema_version"] = json!("cash_valuation_detail.v1");
        body["contract_id"] = json!("lo2cin4bt.cash_valuation_detail.v1");
        body["run_id"] = json!(src.run);
        body["section"] = json!(src.section);
        body["detail_availability"] = json!(if body["series_complete"] == true {
            "full"
        } else {
            "partial"
        });
        body["artifact"] = artifact;
        body["rows"] = Value::Array(values);
        body["pagination"] = json!({"cursor":page.cursor,"next_cursor":page.next(total),"page_size":page.size,
            "total_count":total,"has_more":page.end()<total,"stable_order":"committed_series_order"});
        Ok(body)
    }

    fn events(&self, page: &Page) -> Result<Value, String> {
        let (table, manifest) = self.table(EVENTS)?;
        let total = table.total;
        if manifest["detail_available"] != true
            || manifest["financial_event_count"] != total
            || manifest["seed_key"] != self.owner["request_id"]
            || manifest["build_key"] != self.owner["request_hash"]
        {
            return Err("Cash financial event provenance differs".into());
        }
        let mut counts = [0usize; 3];
        let mut groups = [Vec::new(), Vec::new(), Vec::new()];
        table.scan(None, |index, row| {
            let family = match text(&row.get("event_kind")?)? {
                "accepted_order" | "cancel_requested" | "cancel_acknowledged" => 0,
                "fill" => 1,
                "mark" => 2,
                // Account adjustments count in the ledger but are not orders, fills or marks.
                "cash_interest_accrual" | "stock_borrow_fee" | "corporate_action" => return Ok(()),
                _ => return Err("Unknown cash event kind".into()),
            };
            counts[family] += 1;
            if page.includes(index) {
                let mut row = row.value()?;
                let event: Value =
                    serde_json::from_str(text(&row["canonical_payload"])?).map_err(error)?;
                if row["event_order"] != index + 1
                    || row["stable_event_id"] != event["event_id"]
                    || [
                        "event_kind",
                        "fill_id",
                        "sequence_decimal",
                        "effective_time_decimal",
                    ]
                    .iter()
                    .any(|&k| row[k] != event[k])
                {
                    return Err("Cash event identity mismatch".into());
                }
                for key in [
                    "instrument",
                    "order_id",
                    "quantity_decimal",
                    "price_decimal",
                    "fee_decimal",
                    "side",
                ] {
                    if let Some(value) = event.get(key).filter(|v| **v != "") {
                        row[key] = value.clone();
                    }
                }
                groups[family].push(row);
            }
            Ok(())
        })?;
        let mut availability = json!({});
        for (name, count) in ["orders", "fills", "marks"].into_iter().zip(counts) {
            let reason = (count == 0).then(|| format!("no_verified_{name}_records"));
            availability[name] =
                json!({"available":count>0,"reason":reason,"count":count.to_string()});
        }
        let [orders, fills, marks] = groups;
        let record = self.ledger_record(EVENTS)?;
        Ok(
            json!({"schema_version":"cash_financial_detail.v1","contract_id":"lo2cin4bt.cash_financial_detail.v1",
            "run_id":self.src.run,"candidate_id":self.src.candidate,"section":self.src.section,
            "detail_availability":"full","unavailable_reason":null,"family_availability":availability,
            "retention":{"mode":"full","event_count":total.to_string(),"order_count":counts[0].to_string(),
                "fill_count":counts[1].to_string(),"mark_count":counts[2].to_string(),"financial_digest":manifest["financial_digest"],
                "artifact":{"schema":EVENTS,"relative_path":record["relative_path"],"sha256":hash(record)?,
                    "row_count":total,"byte_count":record["size_bytes"]}},
            "rows":{"orders":orders,"fills":fills,"marks":marks},
            "pagination":{"cursor":page.cursor,"next_cursor":page.next(total),"page_size":page.size,
                "has_next":page.end()<total,"stable_order":"committed_event_order"}}),
        )
    }

    fn projection(&self, page: &Page) -> Result<Value, String> {
        let (table, manifest) = self.table(PROJECTION)?;
        let financial = self
            .src
            .json(self.ledger_record("cash_financial_events_manifest.v1")?)?;
        if financial["financial_digest"] != manifest["financial_digest"]
            || financial["artifact_file_sha256"] != manifest["financial_artifact_sha256"]
            || financial["candidate_id"] != self.src.candidate
            || financial["run_id"] != self.storage
        {
            return Err("Cash projection provenance differs".into());
        }
        let mut total = 0;
        let mut values = Vec::new();
        table.scan(None, |index, row| {
            if row.get("Backtest_id")? != self.src.candidate
                || row.get("record_order")? != index + 1
            {
                return Err("Invalid cash execution owner or order".into());
            }
            let kind = row.get("record_kind")?;
            let section = match text(&kind)? {
                "order" => "cash_orders",
                "fill" => "cash_fills",
                "open_cycle" | "completed_cycle" => "cash_trade_cycles",
                _ => return Err("Unknown cash execution record".into()),
            };
            if section != self.src.section {
                return Ok(());
            }
            if page.includes(total) {
                let mut value: Value =
                    serde_json::from_str(text(&row.get("projection_json")?)?).map_err(error)?;
                if !value.is_object()
                    || ["event_id", "fill_id", "cycle_id", "order_id"]
                        .into_iter()
                        .any(|key| row.get(key).as_ref() != Ok(&value[key]))
                {
                    return Err("Cash projection identity mismatch".into());
                }
                value["record_order"] = json!(index + 1);
                value["record_kind"] = kind;
                values.push(value);
            }
            total += 1;
            Ok(())
        })?;
        if self.src.section == "cash_fills" {
            let (lineage, _) = self.table(LINEAGE)?;
            if lineage.total != total {
                return Err("Cash fill lineage count differs".into());
            }
            let mut selected = std::collections::HashMap::new();
            for fill in &mut values {
                if selected
                    .insert(text(&fill["fill_id"])?.to_owned(), fill)
                    .is_some()
                {
                    return Err("Duplicate cash fill".into());
                }
            }
            lineage.scan(None, |_, row| {
                if let Some(fill) = selected.remove(text(&row.get("fill_id")?)?) {
                    fill["lineage"] = row.value()?;
                }
                Ok(())
            })?;
            if !selected.is_empty() {
                return Err("Missing cash fill lineage".into());
            }
        }
        Ok(
            json!({"available":true,"section":self.src.section,"run_id":self.src.run,"candidate_id":self.src.candidate,
            "rows":values,"pagination":{"offset":page.offset,"row_count":total,"has_next":page.end()<total}}),
        )
    }
}
