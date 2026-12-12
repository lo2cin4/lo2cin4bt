use super::*;
use crate::timeline::TimelineDailyEvent;
use crate::timeline::streamed_results::{run_timeline_to_spool,ReplayBudget,StreamedTimelineResult};

// Both variants own a complete, validated financial result. Staged results never
// pretend to be an inline summary with empty financial arrays.
pub(super) enum CandidateFinancialResult {
    Inline(Box<TimelineAccountingSummary>),
    Staged(Box<StreamedTimelineResult>),
}
impl CandidateFinancialResult {
    pub fn run(input:impl Into<crate::timeline::checkpoint_sources::TimelineExecutionInput>,spool:Option<&std::path::Path>,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))
        ->Result<Self,SignalTimelineError> {
        if let Some(directory)=spool {
            Ok(Self::Staged(Box::new(run_timeline_to_spool(input,directory,
                &ReplayBudget {rows:8192,serialized_bytes:32*1024*1024,row_bytes:32*1024*1024},canceled,progress)?)))
        } else {Ok(Self::Inline(Box::new(crate::timeline::run_timeline_accounting_with_control(input,canceled,progress)?)))}
    }
    pub fn daily_events(&self)->&[TimelineDailyEvent] {
        match self {Self::Inline(result)=>&result.daily_events,Self::Staged(result)=>&result.kernel.daily_events}
    }
    pub fn take_inline_trusted(&mut self)->Result<TrustedSignalTimeline,SignalTimelineError> {
        match self {
            Self::Inline(result)=>Ok(trusted_timeline_from_summary(result)),
            Self::Staged(_)=>Err(SignalTimelineError::ArtifactExport("staged trusted timelines require source transport".into())),
        }
    }
    pub fn release_to_trusted(self,progress:&dyn Fn(&str,usize))->Result<TrustedSignalTimeline,SignalTimelineError> {
        match self {
            Self::Inline(mut result)=>{
                let trusted=trusted_timeline_from_summary(&mut result);
                release_timeline_summary_with_progress(&mut result,progress);Ok(trusted)
            },
            Self::Staged(mut result)=>{
                let audit=result.tables.remove("rebalance_audit").ok_or_else(||SignalTimelineError::ArtifactExport("missing trusted audit".into()))?;
                let trades=result.tables.remove("rebalance_trades").ok_or_else(||SignalTimelineError::ArtifactExport("missing trusted trades".into()))?;
                let mut count=0;
                release_result_rows(&mut result.kernel.daily_events,&mut count,progress);
                release_result_rows(&mut result.kernel.risk_gate_events,&mut count,progress);
                release_result_rows(&mut result.kernel.settlement_events,&mut count,progress);
                if let crate::trade_ledger::LedgerOutput::Inline(ledger)=&mut result.kernel.ledger {
                    for rows in [&mut ledger.cycles,&mut ledger.fills,&mut ledger.summary,&mut ledger.pnl] {
                        release_result_rows(rows,&mut count,progress);
                    }
                }
                TrustedSignalTimeline::retain_staged(result.events,result.action_events,audit,trades)
            },
        }
    }
    pub fn observe(&mut self,observer:&mut CandidateObserver<'_>,index:usize,id:&str,compact:&mut SingleAssetSignalCompactResult)
        ->Result<Option<Value>,SignalTimelineError> {
        use crate::timeline::event_sources::SliceTimelineEvents;
        use crate::result_validator::SliceResultRows;
        match self {
            Self::Inline(result)=>observer(index,id,CandidateAuditView {
                events:&SliceTimelineEvents(&result.events),
                rebalance_audit:&SliceResultRows(&result.result_tables.rebalance_audit),
                rebalance_trades:&SliceResultRows(&result.result_tables.rebalance_trades),
                validation:&mut result.result_validation,
            },compact),
            Self::Staged(result)=>{
                let rebalance=result.tables.get("rebalance_audit").ok_or_else(||SignalTimelineError::ArtifactExport("missing rebalance audit source".into()))?;
                let trades=result.tables.get("rebalance_trades").ok_or_else(||SignalTimelineError::ArtifactExport("missing rebalance trades source".into()))?;
                let events=crate::timeline::event_sources::IndexedTimelineEvents {full:&result.events,actions:&result.action_events};
                observer(index,id,CandidateAuditView {events:&events,rebalance_audit:rebalance,
                    rebalance_trades:trades,validation:&mut result.validation},compact)
            },
        }
    }
    pub fn compact(&self,candidate_id:String,resolved_params:BTreeMap<String,String>,config:&TimelineAccountingConfig,inline_full:bool)
        ->Result<SingleAssetSignalCompactResult,SignalTimelineError> {
        self.compact_with_anchor(candidate_id,resolved_params,config,inline_full,None)
    }
    pub fn compact_with_anchor(&self,candidate_id:String,resolved_params:BTreeMap<String,String>,config:&TimelineAccountingConfig,inline_full:bool,anchor:Option<&str>)
        ->Result<SingleAssetSignalCompactResult,SignalTimelineError> {
        let daily=self.daily_events();
        let metrics=metrics_from_daily_events(&candidate_id,daily,config,anchor)?;
        let (final_equity,intraday_max_drawdown,active_rebalances,average_turnover,average_gross_exposure,validation,timeline)=match self {
            Self::Inline(result)=>(result.final_equity,result.intraday_max_drawdown,result.active_rebalances,
                result.average_turnover,result.average_gross_exposure,&result.result_validation,
                if inline_full {Some((**result).clone())} else {None}),
            Self::Staged(result)=>{
                if inline_full {return Err(SignalTimelineError::ArtifactExport("staged results require managed artifact output".into()));}
                (result.kernel.final_equity,result.kernel.intraday_max_drawdown,result.kernel.active_rebalances,
                    result.kernel.average_turnover,result.kernel.average_gross_exposure,&result.validation,None)
            },
        };
        Ok(SingleAssetSignalCompactResult {candidate_id,resolved_params,final_equity,total_return:metrics.total_return,
            cagr:finite_or_zero(metrics.annualized_return),sharpe:finite_or_zero(metrics.sharpe),max_drawdown:metrics.max_drawdown,
            intraday_max_drawdown,days:daily.len(),active_rebalances,average_turnover,average_gross_exposure,
            exposure_ratio:if daily.is_empty() {0.0} else {daily.iter().filter(|event|event.gross_exposure>1e-12).count() as f64/daily.len() as f64},
            nonzero_return_days:daily.windows(2).filter(|events|simple_return(events[1].equity_after_trade,events[0].equity_after_trade).abs()>1e-12).count()
                +usize::from(anchor.is_some() && daily.first().is_some_and(|d|simple_return(d.equity_after_trade,config.starting_equity).abs()>1e-12)),
            result_validation:validation.clone(),timeline})
    }
    pub fn append(&self,writer:&mut StreamingArtifactWriter,index:usize,id:&str,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))
        ->Result<Option<RustArtifactBundle>,SignalTimelineError> {
        self.append_with_audit(writer,index,id,None,canceled,progress)
    }
    pub fn append_with_audit(&self,writer:&mut StreamingArtifactWriter,index:usize,id:&str,audit:Option<&Value>,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))
        ->Result<Option<RustArtifactBundle>,SignalTimelineError> {
        match self {
            Self::Inline(result)=>writer.append_candidate_with_control(index,id,result,audit,canceled,progress),
            Self::Staged(result)=>writer.append_spooled_candidate(index,id,result,audit,canceled,progress),
        }
    }
    pub fn release(self,progress:&dyn Fn(&str,usize))->Result<(),SignalTimelineError> {
        match self {
            Self::Inline(mut result)=>{release_timeline_summary_with_progress(&mut result,progress);},
            Self::Staged(mut result)=>{
                let directory=result.events.path.parent().ok_or_else(||SignalTimelineError::ArtifactExport("event spool has no parent".into()))?.to_path_buf();
                let mut count=0;
                release_result_rows(&mut result.kernel.daily_events,&mut count,progress);
                release_result_rows(&mut result.kernel.risk_gate_events,&mut count,progress);
                release_result_rows(&mut result.kernel.settlement_events,&mut count,progress);
                if let crate::trade_ledger::LedgerOutput::Inline(ledger)=&mut result.kernel.ledger {
                    for rows in [&mut ledger.cycles,&mut ledger.fills,&mut ledger.summary,&mut ledger.pnl] {
                        release_result_rows(rows,&mut count,progress);
                    }
                }
                drop(result);
                cleanup_financial_spool(&directory)?;
            },
        }
        Ok(())
    }
}
