use super::*;
use arrow_array::RecordBatchReader;

#[derive(Clone, Debug)]
pub(crate) struct StockBasisRow {
    pub source_row_id: String, pub symbol: String, pub session_label: String,
    pub scope: String, pub quote_open: f64, pub quote_high: f64, pub quote_low: f64,
    pub quote_close: f64, pub quote_volume: f64, pub adj_close: Option<f64>, pub dividends: Option<f64>, pub stock_splits: Option<f64>, pub source_basis: String,
    pub basis_asof: String,
}
pub(crate) fn for_each_cancellable_batch<I, F>(mut reader: I, canceled: &dyn Fn() -> bool, mut visit: F) -> Result<(), String>
where I: Iterator<Item = Result<RecordBatch, arrow_schema::ArrowError>>,
      F: FnMut(&RecordBatch) -> Result<(), String> {
    loop {
        if canceled() { return Err("canceled".into()); }
        let Some(batch) = reader.next() else { break; };
        visit(&batch.map_err(|e| e.to_string())?)?;
    }
    if canceled() { return Err("canceled".into()); }
    Ok(())
}

pub(crate) fn read_stock_basis_rows(path: &Path) -> Result<BTreeMap<String, StockBasisRow>, String> {
    read_stock_basis_rows_with_cancellation(path, &|| false)
}

pub(crate) fn read_stock_basis_rows_with_cancellation(path: &Path, canceled: &dyn Fn() -> bool) -> Result<BTreeMap<String, StockBasisRow>, String> {
    if canceled() { return Err("canceled".into()); }
    let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path).map_err(|e|e.to_string())?)
        .map_err(|e|e.to_string())?.with_batch_size(4096).build().map_err(|e|e.to_string())?;
    let mut rows = BTreeMap::new();
    for_each_cancellable_batch(reader, canceled, |batch| append_stock_basis_batch(&mut rows, batch))?;
    Ok(rows)
}
pub(crate) fn append_stock_basis_batch(rows: &mut BTreeMap<String, StockBasisRow>, batch: &RecordBatch) -> Result<(), String> {
        for i in 0..batch.num_rows() {
            let text = |name: &str| -> Result<String,String> {
                let a = batch.column_by_name(name).and_then(|a|a.as_any().downcast_ref::<StringArray>()).ok_or_else(||format!("stock string field {name}"))?;
                if a.is_null(i) {return Err(format!("stock null {name}"));} Ok(a.value(i).to_string())
            };
            let number = |name: &str| -> Result<f64,String> {
                let a = batch.column_by_name(name).and_then(|a|a.as_any().downcast_ref::<Float64Array>()).ok_or_else(||format!("stock numeric field {name}"))?;
                if a.is_null(i)||!a.value(i).is_finite(){return Err(format!("stock nonfinite {name}"));} Ok(a.value(i))
            };
            let optional = |name:&str| -> Result<Option<f64>,String> {
                let a=batch.column_by_name(name).and_then(|a|a.as_any().downcast_ref::<Float64Array>()).ok_or_else(||format!("stock numeric field {name}"))?;
                if a.is_null(i) {Ok(None)} else if !a.value(i).is_finite() {Err(format!("stock nonfinite {name}"))} else {Ok(Some(a.value(i)))}
            };
            let source_basis=text("source_basis")?;
            let splits=optional("stock_splits")?;
            if splits.is_some_and(|ratio|ratio<0.0) { return Err("stock split ratio invalid".into()); }
            if !matches!(source_basis.as_str(),"raw_tradable"|"provider_split_adjusted") {return Err("execution_basis_unresolved: requires proven zero splits through basis as-of".into());}
            let sha=text("source_input_sha256")?;
            if sha.len()!=64 || !sha.bytes().all(|c|c.is_ascii_hexdigit()) {return Err("stock source SHA invalid".into());}
            let row=StockBasisRow {source_row_id:text("source_row_id")?,symbol:text("symbol")?,session_label:text("session_label")?,scope:text("evidence_scope")?,quote_open:number("quote_open")?,quote_high:number("quote_high")?,quote_low:number("quote_low")?,quote_close:number("quote_close")?,quote_volume:number("quote_volume")?,adj_close:optional("adj_close")?,stock_splits:splits,source_basis,dividends:batch.column_by_name("dividends").and_then(|a|a.as_any().downcast_ref::<Float64Array>()).and_then(|a|if a.is_null(i){None}else{Some(a.value(i))}),basis_asof:text("basis_asof")?};
            if row.quote_open<=0.0||row.quote_high<=0.0||row.quote_low<=0.0||row.quote_close<=0.0||row.adj_close.is_some_and(|v|v<=0.0)||row.quote_volume<0.0||row.dividends.is_some_and(|v|!v.is_finite()||v<0.0)||!matches!(row.scope.as_str(),"execution_parent"|"basis_tail")||row.basis_asof.is_empty(){return Err("stock basis/action row invalid".into());}
            if rows.insert(row.source_row_id.clone(),row).is_some(){return Err("duplicate stock source row".into());}
        }
    Ok(())
}
// Preserve provider evidence; only the canonical decision table is projected.
pub(super) fn project_decision_rows(input: &Path, output: &Path, stock: &Path, adjusted: bool, policy: Option<&Value>) -> Result<(),String> {
    let rows=read_stock_basis_rows(stock)?;
    let reader=ParquetRecordBatchReaderBuilder::try_new(File::open(input).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?.with_batch_size(4096).build().map_err(|e|e.to_string())?;
    let schema=reader.schema();
    let mut writer=ArrowWriter::try_new(File::create(output).map_err(|e|e.to_string())?,schema.clone(),None).map_err(|e|e.to_string())?;
    let mut seen=BTreeSet::new();
    for batch in reader {
        let batch=batch.map_err(|e|e.to_string())?;
        let ids=batch.column_by_name("source_row_id").and_then(|a|a.as_any().downcast_ref::<StringArray>()).ok_or("decision source row IDs missing")?;
        let mut columns=batch.columns().to_vec();
        for (field,quote) in [("open",0),("high",1),("low",2),("close",3)] {
            let original=batch.column_by_name(field).and_then(|a|a.as_any().downcast_ref::<Float64Array>()).ok_or("decision price field missing")?;
            let mut values=Vec::with_capacity(batch.num_rows());
            for i in 0..batch.num_rows() {
                let row=rows.get(ids.value(i)).ok_or("stock evidence missing decision parent")?;
                if row.scope!="execution_parent" {return Err("stock tail cannot become decision parent".into());}
                let raw=[row.quote_open,row.quote_high,row.quote_low,row.quote_close][quote];
                if original.value(i).to_bits()!=raw.to_bits(){return Err("provider quote does not match original execution input".into());}
                let value = if adjusted {
                    let adj = row.adj_close.ok_or("adjusted decision requires AdjClose")?;
                    if field == "close" { adj } else { raw * (adj / row.quote_close) }
                } else {
                    raw
                };
                values.push(value);
                seen.insert(row.source_row_id.clone());
            }
            columns[schema.index_of(field).map_err(|e|e.to_string())?]=Arc::new(Float64Array::from(values));
        }
        writer.write(&RecordBatch::try_new(schema.clone(),columns).map_err(|e|e.to_string())?).map_err(|e|e.to_string())?;
    }
    if rows.values().filter(|r|r.scope=="execution_parent").count()!=seen.len(){return Err("stock parent coverage mismatch".into());}
    if let Some(policy) = policy.filter(|p| super::stock_receipts::historical(p)) {
        super::stock_receipts::receipts(policy)?;
        let score_end = policy["basis_tail"]["score_end"].as_str().ok_or("Missing score_end")?;
        if rows.values().any(|r| r.basis_asof != policy["basis_asof"]
            || r.session_label > r.basis_asof
            || (r.session_label.as_str() <= score_end) != (r.scope == "execution_parent"))
        {
            return Err("Stock action evidence differs from the historical cutoff".into());
        }
    } else {
        let symbols:BTreeSet<_>=rows.values().filter(|r|r.scope=="execution_parent").map(|r|r.symbol.clone()).collect();
        for symbol in symbols {
            if !rows.values().any(|r|r.symbol==symbol&&r.scope=="basis_tail"){return Err("stock split identity requires as-of tail evidence".into());}
        }
    }
    writer.close().map_err(|e|e.to_string())?;Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn dividend_pipeline_source_projection_and_nullable_fields() {
        let dir=tempfile::tempdir().unwrap();
        let stock=dir.path().join("stock.parquet");
        let mut arrays:Vec<ArrayRef>=Vec::new();let mut fields=Vec::new();
        for (name,values) in [("source_row_id",vec!["row","tail"]),("symbol",vec!["QQQ","QQQ"]),("session_label",vec!["2020-01-02","2020-01-03"]),("evidence_scope",vec!["execution_parent","basis_tail"]),("source_basis",vec!["provider_split_adjusted","provider_split_adjusted"])] {
            fields.push(Field::new(name,DataType::Utf8,false)); arrays.push(Arc::new(StringArray::from(values)));
        }
        for (name,value) in [("quote_open",10.0),("quote_high",12.0),("quote_low",9.0),("quote_close",10.0),("quote_volume",25.0),("adj_close",8.0),("dividends",0.5),("stock_splits",0.0)] {
            fields.push(Field::new(name,DataType::Float64,false));arrays.push(Arc::new(Float64Array::from(vec![value,value])));
        }
        fields.push(Field::new("basis_asof",DataType::Utf8,false));arrays.push(Arc::new(StringArray::from(vec!["2020-01-04","2020-01-04"])));
        fields.push(Field::new("source_input_sha256",DataType::Utf8,false));arrays.push(Arc::new(StringArray::from(vec!["a".repeat(64),"b".repeat(64)])));
        let batch=RecordBatch::try_new(Arc::new(Schema::new(fields)),arrays).unwrap();
        let mut writer=ArrowWriter::try_new(File::create(&stock).unwrap(),batch.schema(),None).unwrap();writer.write(&batch).unwrap();writer.close().unwrap();
        let input=dir.path().join("provider.parquet");let output=dir.path().join("decision.parquet");
        let schema=Arc::new(Schema::new(vec![Field::new("source_row_id",DataType::Utf8,false),Field::new("open",DataType::Float64,false),Field::new("high",DataType::Float64,false),Field::new("low",DataType::Float64,false),Field::new("close",DataType::Float64,false)]));
        let input_batch=RecordBatch::try_new(schema.clone(),vec![Arc::new(StringArray::from(vec!["row"])),Arc::new(Float64Array::from(vec![10.0])),Arc::new(Float64Array::from(vec![12.0])),Arc::new(Float64Array::from(vec![9.0])),Arc::new(Float64Array::from(vec![10.0]))]).unwrap();
        let mut writer=ArrowWriter::try_new(File::create(&input).unwrap(),schema,None).unwrap();writer.write(&input_batch).unwrap();writer.close().unwrap();
        project_decision_rows(&input,&output,&stock,true,None).unwrap();
        let projected=ParquetRecordBatchReaderBuilder::try_new(File::open(output).unwrap()).unwrap().build().unwrap().next().unwrap().unwrap();
        assert_eq!(projected.column_by_name("open").unwrap().as_any().downcast_ref::<Float64Array>().unwrap().value(0),8.0);
        assert_eq!(read_stock_basis_rows(&stock).unwrap()["row"].quote_open,10.0);
        let mut missing=batch.columns().to_vec();
        missing[batch.schema().index_of("dividends").unwrap()]=Arc::new(Float64Array::from(vec![None,None]));
        let nullable=Arc::new(Schema::new(batch.schema().fields().iter().map(|field|if field.name()=="dividends"{Field::new("dividends",DataType::Float64,true)}else{field.as_ref().clone()}).collect::<Vec<_>>()));
        let missing_batch=RecordBatch::try_new(nullable,missing).unwrap();
        let missing_path=dir.path().join("unknown-dividends.parquet");
        let mut writer=ArrowWriter::try_new(File::create(&missing_path).unwrap(),missing_batch.schema(),None).unwrap();writer.write(&missing_batch).unwrap();writer.close().unwrap();
        let unknown=read_stock_basis_rows(&missing_path).unwrap();
        assert!(unknown["row"].dividends.is_none());
        assert!(require_stock_action_coverage(&unknown).unwrap_err().contains("source_required"));
        project_decision_rows(&input,&dir.path().join("price-only-decision.parquet"),&missing_path,true,None).unwrap();
        let mut zero=unknown.clone();for row in zero.values_mut(){row.dividends=Some(0.0);}
        require_stock_action_coverage(&zero).unwrap();
        assert!(!crate::cash_quantity_contract::corporate_actions_enabled(&serde_json::json!({"stock_price_basis_policy":{}})).unwrap());
        assert!(crate::cash_quantity_contract::corporate_actions_enabled(&serde_json::json!({"corporate_actions":{"mode":"source_required","source":"same_provider"}})).unwrap());
        assert!(crate::cash_quantity_contract::corporate_actions_enabled(&serde_json::json!({"corporate_actions":{"mode":"disabled","source":"same_provider"}})).is_err());
        let mut raw_arrays=missing_batch.columns().to_vec();
        raw_arrays[missing_batch.schema().index_of("source_basis").unwrap()]=Arc::new(StringArray::from(vec!["raw_tradable","raw_tradable"]));
        raw_arrays[missing_batch.schema().index_of("adj_close").unwrap()]=Arc::new(Float64Array::from(vec![None,None]));
        let raw_schema=Arc::new(Schema::new(missing_batch.schema().fields().iter().map(|f|if f.name()=="adj_close" {Field::new("adj_close",DataType::Float64,true)}else{f.as_ref().clone()}).collect::<Vec<_>>()));
        let raw_batch=RecordBatch::try_new(raw_schema,raw_arrays).unwrap();
        let raw_path=dir.path().join("raw-null-adj.parquet");
        let mut writer=ArrowWriter::try_new(File::create(&raw_path).unwrap(),raw_batch.schema(),None).unwrap();writer.write(&raw_batch).unwrap();writer.close().unwrap();
        assert!(read_stock_basis_rows(&raw_path).unwrap()["row"].adj_close.is_none());
        project_decision_rows(&input,&dir.path().join("raw-decision.parquet"),&raw_path,false,None).unwrap();
        assert!(project_decision_rows(&input,&dir.path().join("bad-adjusted.parquet"),&raw_path,true,None).is_err());
        let mut wrong=batch.columns().to_vec();wrong[batch.schema().index_of("stock_splits").unwrap()]=Arc::new(Float64Array::from(vec![0.0,2.0]));
        let bad=RecordBatch::try_new(batch.schema(),wrong).unwrap();let path=dir.path().join("split.parquet");
        let mut writer=ArrowWriter::try_new(File::create(&path).unwrap(),bad.schema(),None).unwrap();writer.write(&bad).unwrap();writer.close().unwrap();
        assert_eq!(read_stock_basis_rows(&path).unwrap()["tail"].stock_splits,Some(2.0));
    }
}

/// Calendar facts only. Supplied sessions are execution sessions, never basis-tail rows.
pub(crate) fn first_dividend_settlement_session(ex_date:&str, days:u32, sessions:&BTreeSet<String>) -> Result<Option<(String,String)>,String> {
    if !(1..=3660).contains(&days) {return Err("invalid simulated dividend settlement delay".into());}
    let ex=chrono::NaiveDate::parse_from_str(ex_date,"%Y-%m-%d").map_err(|e|e.to_string())?;
    let due=ex.checked_add_days(chrono::Days::new(days as u64)).ok_or("settlement date overflow")?.format("%Y-%m-%d").to_string();
    Ok(sessions.range(due.clone()..).find(|date|date.as_str()>ex_date).map(|date|(due.clone(),date.clone())))
}
#[cfg(test)]
mod settlement_calendar_tests {
    use super::*;
    #[test]
    fn stock_actions_simulated_due_session_and_no_bar_no_payment() {
        let sessions=BTreeSet::from(["2024-02-02".into(),"2024-02-05".into(),"2024-02-06".into()]);
        assert_eq!(first_dividend_settlement_session("2024-01-04",30,&sessions).unwrap(),Some(("2024-02-03".into(),"2024-02-05".into())));
        assert_eq!(first_dividend_settlement_session("2024-02-01",30,&sessions).unwrap(),None);
        assert!(first_dividend_settlement_session("2024-01-04",0,&sessions).is_err());
    }
}

pub(crate) fn require_stock_action_coverage(rows:&BTreeMap<String,StockBasisRow>)->Result<(),String> {
    if rows.is_empty() || rows.values().any(|row|row.dividends.is_none()) {return Err("corporate_actions source_required: dividend/split event coverage is unavailable".into());}
    Ok(())
}
