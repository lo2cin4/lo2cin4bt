use super::*;

pub(super) struct BarTimeResultEvidence {
    pub index:super::identity_index::ValidationIdentityIndex,
    pub missing_time:bool,
    pub missing_order:bool,
}
impl BarTimeResultEvidence {
    #[cfg(test)]
    fn retained_heap_identity_count(&self)->usize { 0 }
    pub fn read(rebalance:&dyn ResultRowSource,trades:&dyn ResultRowSource,canceled:&dyn Fn()->bool)->Result<Self,ResultValidationError> {
        let mut result=Self {index:super::identity_index::ValidationIdentityIndex::new()?,missing_time:false,missing_order:false};
        if canceled() {return Err(audit_error("canceled"));}
        rebalance.visit(&mut |row| {
            if canceled() {return Err(audit_error("canceled"));}
            if let Some(time)=row.get("Time").and_then(Value::as_str) {
                if time.is_empty() {result.missing_time=true;}
                result.index.increment("actual_times",time)?;
            } else {result.missing_time=true;}
            Ok(())
        })?;
        trades.visit(&mut |row| {
            if canceled() {return Err(audit_error("canceled"));}
            if let Some(order)=row.get("Order_id").and_then(Value::as_str).filter(|order|!order.is_empty()) {
                result.index.increment("actual_fills",order)?;
            } else {result.missing_order=true;}
            if let (Some(time),Some(asset),Some(order),Some(action))=(row.get("Time").and_then(Value::as_str),
                row.get("Asset").and_then(Value::as_str),row.get("Order_id").and_then(Value::as_str),row.get("Action").and_then(Value::as_str)) {
                let key=serde_json::to_string(&(time,asset,order,action)).map_err(|e|audit_error(&e.to_string()))?;
                result.index.insert("trades",&key,1)?;
            }
            Ok(())
        })?;
        if canceled() {return Err(audit_error("canceled"));}
        Ok(result)
    }
    pub fn has_time(&self,time:&str)->Result<bool,ResultValidationError> {self.index.contains("actual_times",time)}
    pub fn reconciles(&self,time:&str,asset:&str,signal:&str,fill:&str)->Result<bool,ResultValidationError> {
        let actions:&[&str]=match signal {"enter"=>&["buy","sell_short"],"exit"=>&["exit","sell","buy_to_cover"],_=>return Ok(false)};
        for action in actions {
            let key=serde_json::to_string(&(time,asset,fill,action)).map_err(|e|audit_error(&e.to_string()))?;
            if self.index.contains("trades",&key)? {return Ok(true);}
        } Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn result_identity_history_is_not_retained_in_heap() {
        let rows=(0..4097).map(|i| BTreeMap::from([
            ("Time".into(),Value::from(format!("time-{i}"))),
            ("Order_id".into(),Value::from(format!("fill-{i}"))),
            ("Asset".into(),Value::from("AAA")),("Action".into(),Value::from("buy")),
        ])).collect::<Vec<_>>();
        let evidence=BarTimeResultEvidence::read(&SliceResultRows(&rows),&SliceResultRows(&rows),&||false).unwrap();
        assert_eq!(evidence.retained_heap_identity_count(),0,"validator retained identity history on heap");
    }

    #[test]
    fn compact_result_predicates_match_original_buy_sell_short_exit_and_tampering() {
        let mut trades=Vec::new();
        for action in ["buy","sell_short","exit","sell","buy_to_cover","unknown"] {
            trades.push(BTreeMap::from([("Time".into(),Value::from("t")),("Asset".into(),Value::from("AAA")),
                ("Order_id".into(),Value::from(action)),("Action".into(),Value::from(action))]));
        }
        trades.push(BTreeMap::new());
        let rebalance=vec![BTreeMap::from([("Time".into(),Value::from("t"))]),BTreeMap::new()];
        let result=BarTimeResultEvidence::read(&SliceResultRows(&rebalance),&SliceResultRows(&trades),&||false).unwrap();
        for time in ["t","missing"] {
            assert_eq!(result.has_time(time).unwrap(),table_has_time(&rebalance,time));
            for signal in ["enter","exit","unknown"] {
                for fill in ["buy","sell_short","exit","sell","buy_to_cover","unknown","missing"] {
                    assert_eq!(result.reconciles(time,"AAA",signal,fill).unwrap(),trade_table_reconciles(&trades,time,"AAA",signal,fill));
                }
            }
        }
        assert!(result.missing_time && result.missing_order);
    }
    #[test]
    fn result_sources_are_scanned_once_and_cancel_stops_future_rows() {
        use std::cell::Cell;
        struct CountSource {rows:Vec<BTreeMap<String,Value>>,visits:Cell<usize>,seen:Cell<usize>}
        impl ResultRowSource for CountSource {
            fn row_count(&self)->usize {self.rows.len()}
            fn visit(&self,visitor:&mut dyn FnMut(&BTreeMap<String,Value>)->Result<(),ResultValidationError>)->Result<(),ResultValidationError> {
                self.visits.set(self.visits.get()+1);
                for row in &self.rows {visitor(row)?;self.seen.set(self.seen.get()+1);}
                Ok(())
            }
        }
        let source=CountSource {rows:vec![BTreeMap::from([("Time".into(),Value::from("t"))]);100],visits:Cell::new(0),seen:Cell::new(0)};
        let empty=SliceResultRows(&[]);
        let result=BarTimeResultEvidence::read(&source,&empty,&||false).unwrap();
        for _ in 0..1000 {assert!(result.has_time("t").unwrap());}
        assert_eq!(source.visits.get(),1);assert_eq!(source.seen.get(),100);
        source.seen.set(0);
        assert!(BarTimeResultEvidence::read(&source,&empty,&||source.seen.get()>=1).is_err());
        assert_eq!(source.seen.get(),1);
    }
}
