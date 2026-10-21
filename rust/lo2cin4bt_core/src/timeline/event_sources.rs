use super::{TimelineAccountingError,TimelineCheckpointEvent};
use crate::result_validator::JsonLinesResultRows;

pub(crate) trait TimelineEventSource {
    fn visit_events(&self,canceled:&dyn Fn()->bool,
        visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)
        ->Result<(),TimelineAccountingError>;
    fn visit_action_events(&self,canceled:&dyn Fn()->bool,
        visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)
        ->Result<(),TimelineAccountingError> {
        self.visit_events(canceled,visitor)
    }
}
pub(crate) struct SliceTimelineEvents<'a>(pub &'a [TimelineCheckpointEvent]);
impl TimelineEventSource for SliceTimelineEvents<'_> {
    fn visit_events(&self,canceled:&dyn Fn()->bool,visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)->Result<(),TimelineAccountingError> {
        if canceled() {return Err(TimelineAccountingError::Canceled);}
        for event in self.0 {
            if canceled() {return Err(TimelineAccountingError::Canceled);}
            visitor(event)?;
        }
        if canceled() {return Err(TimelineAccountingError::Canceled);}
        Ok(())
    }
}
impl TimelineEventSource for JsonLinesResultRows {
    fn visit_events(&self,canceled:&dyn Fn()->bool,visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)->Result<(),TimelineAccountingError> {
        let mut callback_error=None;
        let result=self.visit_typed_rows::<TimelineCheckpointEvent>(canceled,&mut |event,_| {
            visitor(&event).map_err(|error| {
                let message=error.to_string();callback_error=Some(error);
                crate::result_validator::ResultValidationError(message)
            })
        });
        if let Some(error)=callback_error {return Err(error);}
        if canceled() {return Err(TimelineAccountingError::Canceled);}
        result?;Ok(())
    }
}

// This projection is built by the same event sink, in original row order.
// Verify the complete event bytes before using it, so changed full history
// cannot hide behind a valid small index. All actions, including no-ops, remain.
pub(crate) struct IndexedTimelineEvents<'a> {
    pub full:&'a JsonLinesResultRows,
    pub actions:&'a JsonLinesResultRows,
}
impl TimelineEventSource for IndexedTimelineEvents<'_> {
    fn visit_events(&self,canceled:&dyn Fn()->bool,visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)->Result<(),TimelineAccountingError> {
        self.full.visit_events(canceled,visitor)
    }
    fn visit_action_events(&self,canceled:&dyn Fn()->bool,visitor:&mut dyn FnMut(&TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)->Result<(),TimelineAccountingError> {
        self.full.verify_sealed_content(canceled).map_err(|error|if canceled() {TimelineAccountingError::Canceled} else {error.into()})?;
        self.actions.visit_events(canceled,visitor)
    }
}

#[cfg(test)]
mod projection_tests {
    use super::*;
    use crate::result_validator::JsonLinesResultWriter;
    use std::collections::BTreeMap;
    fn event(index:usize,with_actions:bool)->TimelineCheckpointEvent {
        let action=super::super::TimelineActionEvent {
            action:"set_target_weights".into(),reason:Some("沒有成交\"\n".into()),skipped:false,skip_reason:None,
            turnover:0.0,trade_cost:0.0,before_weights:BTreeMap::new(),target_weights:BTreeMap::new(),
            orders:Vec::new(),settlements:Vec::new(),risk_gate_events:Vec::new(),
        };
        TimelineCheckpointEvent {date:format!("2024-01-0{}",index+1),phase:"close".into(),
            equity_before_return:100.0,equity_before_trade:100.0,equity_after_trade:100.0,
            portfolio_return:0.0,turnover:0.0,trade_cost:0.0,borrow_cost:0.0,cost_drag:0.0,cash_weight:1.0,
            gross_exposure:0.0,active_positions:0,target_weights:BTreeMap::new(),drift_weights:BTreeMap::new(),
            contribution:BTreeMap::from([("後來才出現的資產".into(),-0.0)]),
            actions:if with_actions {vec![action.clone(),action]} else {Vec::new()},
        }
    }
    #[test]
    fn action_projection_preserves_every_action_including_no_ops_and_checks_full_bytes() {
        let directory=tempfile::tempdir().unwrap();
        let mut full=JsonLinesResultWriter::create(directory.path().join("events.jsonl"),65536).unwrap();
        let mut actions=JsonLinesResultWriter::create(directory.path().join("actions.jsonl"),65536).unwrap();
        let rows=[event(0,false),event(1,true),event(2,true)];
        for row in &rows {full.append_serializable(row).unwrap();if !row.actions.is_empty() {actions.append_serializable(row).unwrap();}}
        let full=full.finish().unwrap();let actions=actions.finish().unwrap();
        let indexed=IndexedTimelineEvents {full:&full,actions:&actions};
        let mut seen=Vec::new();indexed.visit_action_events(&||false,&mut |row| {seen.push(row.clone());Ok(())}).unwrap();
        assert_eq!(serde_json::to_vec(&seen).unwrap(),serde_json::to_vec(&rows[1..]).unwrap());
        assert_eq!(seen.iter().map(|row|row.actions.len()).sum::<usize>(),4,"no-ops or original action indices disappeared");
        let mut count=0;indexed.visit_events(&||false,&mut |_|{count+=1;Ok(())}).unwrap();assert_eq!(count,3,"complete history was truncated");
        assert!(matches!(indexed.visit_action_events(&||true,&mut |_|panic!("canceled index delivered")),Err(TimelineAccountingError::Canceled)));
        let bytes=std::fs::read_to_string(&full.path).unwrap();let changed=bytes.replacen("2024","2034",1);assert_ne!(bytes,changed);
        std::fs::write(&full.path,changed).unwrap();
        assert!(indexed.visit_action_events(&||false,&mut |_|panic!("changed full history hid behind an index")).is_err());
    }
    #[test]
    fn changed_action_index_cannot_prove_a_valid_result() {
        let directory=tempfile::tempdir().unwrap();
        let row=event(0,true);
        let mut full=JsonLinesResultWriter::create(directory.path().join("events.jsonl"),65536).unwrap();
        let mut actions=JsonLinesResultWriter::create(directory.path().join("actions.jsonl"),65536).unwrap();
        full.append_serializable(&row).unwrap();actions.append_serializable(&row).unwrap();
        let full=full.finish().unwrap();let actions=actions.finish().unwrap();
        let bytes=std::fs::read_to_string(&actions.path).unwrap();std::fs::write(&actions.path,bytes.replacen("2024","2034",1)).unwrap();
        let indexed=IndexedTimelineEvents {full:&full,actions:&actions};
        assert!(indexed.visit_action_events(&||false,&mut |_|Ok(())).is_err());
    }
}
