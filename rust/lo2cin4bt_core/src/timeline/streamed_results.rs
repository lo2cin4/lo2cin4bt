//! Staged canonical sources from the existing financial kernel and row builders.
//! This is not a published artifact or a replacement for the managed Full result.
use super::*;
use crate::result_validator::{JsonLinesResultRows, JsonLinesResultWriter,
    ResultRowSource, ResultTableSourceView, validate_result_table_sources_with_ledger};
use std::path::Path;

// Preserve source ownership and exact row order while checking cancellation in
// every validation and hash pass, including complete ledger scans.
struct ControlledRows<'a> {
    source: &'a dyn ResultRowSource,
    canceled: &'a dyn Fn()->bool,
    progress: &'a dyn Fn(&str,usize),
}
impl ResultRowSource for ControlledRows<'_> {
    fn row_count(&self)->usize {self.source.row_count()}
    fn visit(&self,visitor:&mut dyn FnMut(&BTreeMap<String,serde_json::Value>)->Result<(),ResultValidationError>)->Result<(),ResultValidationError> {
        let mut seen=0;
        if (self.canceled)() {return Err(ResultValidationError("canceled".into()));}
        self.source.visit(&mut |row| {
            if (self.canceled)() {return Err(ResultValidationError("canceled".into()));}
            visitor(row)?;
            seen+=1;
            if seen%1024==0 {(self.progress)("result_validation_rows",seen);}
            if (self.canceled)() {return Err(ResultValidationError("canceled".into()));}
            Ok(())
        })?;
        (self.progress)("result_validation_rows",seen);
        if (self.canceled)() {return Err(ResultValidationError("canceled".into()));}
        Ok(())
    }

    fn visit_hash_rows(
        &self,
        visitor: &mut dyn FnMut(&[u8]) -> Result<(), ResultValidationError>,
    ) -> Result<(), ResultValidationError> {
        let mut seen = 0;
        if (self.canceled)() { return Err(ResultValidationError("canceled".into())); }
        self.source.visit_hash_rows(&mut |bytes| {
            if (self.canceled)() { return Err(ResultValidationError("canceled".into())); }
            visitor(bytes)?;
            seen += 1;
            if seen % 1024 == 0 { (self.progress)("result_validation_rows", seen); }
            if (self.canceled)() { return Err(ResultValidationError("canceled".into())); }
            Ok(())
        })?;
        (self.progress)("result_validation_rows", seen);
        if (self.canceled)() { return Err(ResultValidationError("canceled".into())); }
        Ok(())
    }
}

pub(crate) struct StreamedTimelineResult {
    pub kernel: TimelineKernelSummary,
    pub events: JsonLinesResultRows,
    pub action_events: JsonLinesResultRows,
    pub tables: BTreeMap<&'static str, JsonLinesResultRows>,
    pub validation: ResultValidationReport,
}

pub(crate) struct ReplayBudget {
    pub rows: usize,
    pub serialized_bytes: usize,
    pub row_bytes: usize,
}

fn io_error(error: impl std::fmt::Display) -> TimelineAccountingError {
    ResultValidationError(error.to_string()).into()
}

// Read and decode each checkpoint once, then materialize one table at a time.
// Each table retains its own cross-batch collapse state. Four output builders
// never coexist, so this preserves the existing per-builder replay budget.
fn build_checkpoint_spools(
    events: &JsonLinesResultRows, kernel: &TimelineKernelSummary,
    assets: &BTreeSet<String>, directory: &Path, budget: &ReplayBudget,
    canceled: &dyn Fn() -> bool, progress: &dyn Fn(&str, usize),
) -> Result<BTreeMap<&'static str, JsonLinesResultRows>, TimelineAccountingError> {
    let names = ["execution_equity_curve", "holdings", "rebalance_audit", "rebalance_trades"];
    let mut writers = names.iter().map(|name|
        JsonLinesResultWriter::create(directory.join(format!("{name}.jsonl")), budget.row_bytes)
    ).collect::<Result<Vec<_>, _>>()?;
    let mut pending = vec![None; names.len()];
    let mut consumed = [0; 4];
    let mut callback_error = None;
    let result = events.visit_typed_batches::<TimelineCheckpointEvent>(
        budget.rows, budget.serialized_bytes, canceled, &mut |batch| {
            for (index, name) in names.iter().enumerate() {
                let rows = match *name {
                    "execution_equity_curve" => build_execution_equity_rows(
                        &batch, &kernel.config.session_label_by_event_time, assets),
                    "holdings" => build_holding_rows(&batch),
                    "rebalance_audit" => build_rebalance_rows(&batch),
                    _ => build_trade_rows(&batch),
                };
                let mut append = |row| { writers[index].append(&row)?; Ok(()) };
                if let Err(error) = emit_materialized_batch(rows, batch.len(), name,
                    index == 0, canceled, progress, &mut append,
                    &mut pending[index], &mut consumed[index]) {
                    let message = error.to_string();
                    callback_error = Some(error);
                    return Err(ResultValidationError(message));
                }
            }
            progress("result_execution_replay_rows", consumed[0]);
            Ok(())
        });
    if let Some(error) = callback_error { return Err(error); }
    if canceled() { return Err(TimelineAccountingError::Canceled); }
    result?;
    let mut tables = BTreeMap::new();
    for ((name, mut writer), pending) in names.into_iter().zip(writers).zip(pending) {
        finish_materialized_batch(canceled,
            &mut |row| { writer.append(&row)?; Ok(()) }, pending)?;
        tables.insert(name, writer.finish()?);
    }
    Ok(tables)
}

// Ledger rows and closed-cycle state are staged with bounded caches.
// Daily/risk/settlement metadata and some input owners still require whole-job qualification.
pub(crate) fn run_timeline_to_spool(
    input: impl Into<super::checkpoint_sources::TimelineExecutionInput>, directory: &Path, budget: &ReplayBudget,
    canceled: &dyn Fn()->bool, progress: &dyn Fn(&str,usize),
) -> Result<StreamedTimelineResult,TimelineAccountingError> {
    if canceled() {return Err(TimelineAccountingError::Canceled);}
    if budget.rows==0 || budget.serialized_bytes==0 || budget.row_bytes==0 {
        return Err(io_error("invalid timeline spool budget"));
    }
    let input=input.into();
    validate_config(input.config())?;
    std::fs::create_dir(directory).map_err(io_error)?;
    let mut writer=JsonLinesResultWriter::create(directory.join("events.jsonl"),budget.row_bytes)?;
    let mut action_writer=JsonLinesResultWriter::create(directory.join("action_events.jsonl"),budget.row_bytes)?;
    let mut assets=BTreeSet::new();
    let kernel=input.run_staged(canceled,progress,&mut |event| {
        writer.append_serializable(&event)?;
        if !event.actions.is_empty() {action_writer.append_serializable(&event)?;}
        for key in event.target_weights.keys().chain(event.contribution.keys()) {
            if !assets.contains(key) {assets.insert(key.clone());}
        }
        Ok(())
    })?;
    let events=writer.finish()?;
    let action_events=action_writer.finish()?;
    progress("result_materialization_started",0);
    // Already collected while writing: no second full event decode is needed.
    progress("result_execution_assets_scanned",events.row_count());
    if canceled() {return Err(TimelineAccountingError::Canceled);}
    let mut tables = build_checkpoint_spools(
        &events, &kernel, &assets, directory, budget, canceled, progress)?;
    let daily_assets=kernel.daily_events.iter().flat_map(|event|
        event.target_weights.keys().chain(event.contribution.keys()).cloned()).collect();
    for name in ["equity_curve","risk_gate_events","settlements"] {
        let mut writer=JsonLinesResultWriter::create(directory.join(format!("{name}.jsonl")),budget.row_bytes)?;
        let mut append=|row| {writer.append(&row)?;Ok(())};
        match name {
            "equity_curve"=>visit_materialized_rows_with_control(&kernel.daily_events,name,false,canceled,progress,
                |batch|build_equity_rows(batch,&daily_assets,kernel.config.sparse_weights),&mut append)?,
            "risk_gate_events"=>visit_materialized_rows_with_control(&kernel.risk_gate_events,name,false,canceled,progress,
                build_risk_gate_rows,&mut append)?,
            _=>visit_materialized_rows_with_control(&kernel.settlement_events,name,false,canceled,progress,
                build_settlement_rows,&mut append)?,
        }
        tables.insert(name,writer.finish()?);
    }
    progress("result_materialization_completed",kernel.checkpoints);
    if canceled() {return Err(TimelineAccountingError::Canceled);}
    let crate::trade_ledger::LedgerOutput::Staged(ledger)=&kernel.ledger else {
        return Err(io_error("staged timeline requires complete staged ledger sources"));
    };
    let controlled=|source|ControlledRows {source,canceled,progress};
    let equity=controlled(&tables["equity_curve"] as &dyn ResultRowSource);
    let execution=controlled(&tables["execution_equity_curve"] as &dyn ResultRowSource);
    let holdings=controlled(&tables["holdings"] as &dyn ResultRowSource);
    let audit=controlled(&tables["rebalance_audit"] as &dyn ResultRowSource);
    let trades=controlled(&tables["rebalance_trades"] as &dyn ResultRowSource);
    let risk=controlled(&tables["risk_gate_events"] as &dyn ResultRowSource);
    let settlements=controlled(&tables["settlements"] as &dyn ResultRowSource);
    let cycles=controlled(&ledger.cycles as &dyn ResultRowSource);
    let fills=controlled(&ledger.fills as &dyn ResultRowSource);
    let pnl=controlled(&ledger.pnl as &dyn ResultRowSource);
    let validation=validate_result_table_sources_with_ledger(ResultTableSourceView {
        result_schema_version:"rust_timeline_result_tables.v1",
        equity_curve:&equity, execution_equity_curve:&execution,
        holdings:&holdings, rebalance_audit:&audit, rebalance_trades:&trades,
        risk_gate_events:&risk,settlements:&settlements,asset_ledger:None,
    },Some(crate::trade_ledger::LedgerSourceView {
        cycles:&cycles,fills:&fills,summary:&ledger.summary,pnl:Some(&pnl),
    }),&|bytes|progress("result_hash_bytes",bytes))
        .map_err(|error|if canceled() {TimelineAccountingError::Canceled} else {error.into()})?;
    progress("result_validation_completed",kernel.checkpoints);
    if canceled() {return Err(TimelineAccountingError::Canceled);}
    Ok(StreamedTimelineResult {kernel,events,action_events,tables,validation})
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn controlled_hash_preserves_raw_forwarding_cancel_and_row_progress() {
        let directory = tempfile::tempdir().unwrap();
        let mut writer = JsonLinesResultWriter::create(directory.path().join("controlled"), 1024).unwrap();
        for _ in 0..1025 { writer.append(&BTreeMap::from([("n".into(), serde_json::json!(1))])).unwrap(); }
        let source = writer.finish().unwrap();
        let canceled = std::cell::Cell::new(true);
        let observed = std::cell::RefCell::new(Vec::new());
        let cancel = || canceled.get();
        let progress = |_: &str, n| observed.borrow_mut().push(n);
        let rows = ControlledRows { source: &source, canceled: &cancel, progress: &progress };
        assert!(rows.visit_hash_rows(&mut |_| panic!("canceled row delivered")).is_err());
        canceled.set(false);
        let mut seen = 0;
        rows.visit_hash_rows(&mut |bytes| { assert_eq!(bytes, b"{\"n\":1}"); seen += 1; Ok(()) }).unwrap();
        assert_eq!(seen, 1025);
        assert_eq!(*observed.borrow(), vec![1024, 1025]);
        seen = 0;
        assert!(rows.visit_hash_rows(&mut |_| { seen += 1; canceled.set(true); Ok(()) }).is_err());
        assert_eq!(seen, 1);
    }
    fn input()->TimelineAccountingInput {
        TimelineAccountingInput {config:TimelineAccountingConfig {starting_equity:100.0,cost_rate:0.001,..Default::default()},
            checkpoints:vec![
                TimelineCheckpointInput {date:"2024-01-02".into(),phase:"open".into(),returns:BTreeMap::from([("AAA".into(),0.0)]),
                    actions:vec![TimelineActionInput {action:"enter".into(),target_weights:BTreeMap::from([("AAA".into(),1.0)]),reason:None}]},
                TimelineCheckpointInput {date:"2024-01-02".into(),phase:"close".into(),returns:BTreeMap::from([("AAA".into(),0.1)]),actions:Vec::new()},
                TimelineCheckpointInput {date:"2024-01-03".into(),phase:"open".into(),returns:BTreeMap::from([("AAA".into(),-0.02),("LATE".into(),0.0)]),
                    actions:vec![TimelineActionInput {action:"set_target_weights".into(),target_weights:BTreeMap::from([("LATE".into(),1.0)]),reason:None}]},
                TimelineCheckpointInput {date:"2024-01-03".into(),phase:"close".into(),returns:BTreeMap::from([("LATE".into(),0.03)]),actions:Vec::new()},
            ]}
    }
    #[test]
    fn cancellation_during_canonical_validation_never_returns_a_complete_result() {
        let directory=tempfile::tempdir().unwrap();
        let canceled=std::cell::Cell::new(false);
        let result=run_timeline_to_spool(input(),&directory.path().join("cancel-validation"),
            &ReplayBudget {rows:1,serialized_bytes:65536,row_bytes:65536},
            &||canceled.get(),&|phase,_| {
                if phase=="result_validation_rows" {canceled.set(true);}
            });
        assert!(canceled.get(),"must reach canonical validation");
        assert!(matches!(result,Err(TimelineAccountingError::Canceled)));
    }
    #[test]
    fn controlled_source_stops_before_reading_the_next_row_after_cancel() {
        let rows=crate::result_validator::SliceResultRows(&[BTreeMap::new(),BTreeMap::new()]);
        let canceled=std::cell::Cell::new(false);
        let controlled=ControlledRows {source:&rows,canceled:&||canceled.get(),progress:&|_,_|{}};
        let mut visited=0;
        let result=controlled.visit(&mut |_|{visited+=1;canceled.set(true);Ok(())});
        assert!(result.is_err());assert_eq!(visited,1);
    }
    #[test]
    fn all_canonical_sources_and_validation_match_original_financial_run() {
        let old=run_timeline_accounting(input()).unwrap();
        let directory=tempfile::tempdir().unwrap();
        let result=run_timeline_to_spool(input(),&directory.path().join("stage"),
            &ReplayBudget {rows:1,serialized_bytes:65536,row_bytes:65536},&||false,&|_,_|{}).unwrap();
        assert_eq!(result.kernel.final_equity.to_bits(),old.final_equity.to_bits());
        assert_eq!(result.events.row_count(),old.events.len());
        let expected=&old.result_tables;
        for (name,rows) in [("equity_curve",&expected.equity_curve),("execution_equity_curve",&expected.execution_equity_curve),
            ("holdings",&expected.holdings),("rebalance_audit",&expected.rebalance_audit),
            ("rebalance_trades",&expected.rebalance_trades),("risk_gate_events",&expected.risk_gate_events),("settlements",&expected.settlements)] {
            let mut seen=Vec::new();result.tables[name].visit(&mut |row| {seen.push(row.clone());Ok(())}).unwrap();
            assert_eq!(&seen,rows,"{name}");
        }
        assert_eq!(serde_json::to_value(result.validation).unwrap(),serde_json::to_value(old.result_validation).unwrap());
    }
    #[test]
    fn checkpoint_tables_use_one_replay_with_exact_rows_at_each_budget() {
        let old = run_timeline_accounting(input()).unwrap();
        for rows in [1, 2, 8192] {
            let directory = tempfile::tempdir().unwrap();
            let replay_rows = std::cell::Cell::new(0);
            let result = run_timeline_to_spool(input(), &directory.path().join("stage"),
                &ReplayBudget { rows, serialized_bytes: 65536, row_bytes: 65536 },
                &|| false, &|phase, count| {
                    if phase == "result_execution_replay_rows" { replay_rows.set(count); }
                }).unwrap();
            assert_eq!(replay_rows.get(), old.events.len(), "one shared replay must consume every event once");
            for (name, expected) in [
                ("execution_equity_curve", &old.result_tables.execution_equity_curve),
                ("holdings", &old.result_tables.holdings),
                ("rebalance_audit", &old.result_tables.rebalance_audit),
                ("rebalance_trades", &old.result_tables.rebalance_trades),
            ] {
                let mut actual = Vec::new();
                result.tables[name].visit(&mut |row| { actual.push(row.clone()); Ok(()) }).unwrap();
                assert_eq!(&actual, expected, "{name}, budget {rows}");
            }
            assert_eq!(serde_json::to_value(&result.validation).unwrap(),
                serde_json::to_value(&old.result_validation).unwrap());
        }
    }
    #[test]
    fn spool_refuses_existing_directory_and_cancel_never_returns_complete_result() {
        let directory=tempfile::tempdir().unwrap();
        let budget=ReplayBudget {rows:1,serialized_bytes:65536,row_bytes:65536};
        assert!(run_timeline_to_spool(input(),directory.path(),&budget,&||false,&|_,_|{}).is_err());
        let canceled=std::cell::Cell::new(false);
        let result=run_timeline_to_spool(input(),&directory.path().join("cancel"),&budget,&||canceled.get(),&|phase,_| {
            if phase=="result_execution_assets_scanned" {canceled.set(true);}
        });
        assert!(matches!(result,Err(TimelineAccountingError::Canceled)));
    }
}
