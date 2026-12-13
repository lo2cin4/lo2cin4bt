use super::*;
use crate::timeline::checkpoint_sources::{OrderedCheckpointSource,TimelineExecutionInput};
use std::sync::Arc;

pub(super) fn stable_checkpoint_order(dates:&[String])->Vec<usize> {
    let mut order=(0..dates.len()*2).collect::<Vec<_>>();
    order.sort_by(|left,right|dates[left/2].cmp(&dates[right/2]).then((left%2).cmp(&(right%2))));
    order
}

pub(super) struct SingleAssetCheckpointContext {
    asset:String,dates:Arc<Vec<String>>,returns:Arc<SessionReturnSeries>,order:Arc<Vec<usize>>,
}
impl SingleAssetCheckpointContext {
    pub fn new(asset:String,dates:Vec<String>,returns:Arc<SessionReturnSeries>)->Self {
        let order=Arc::new(stable_checkpoint_order(&dates));
        Self {asset,dates:Arc::new(dates),returns,order}
    }
    #[expect(clippy::too_many_arguments, reason = "Keep route, source, timeline and cancellation inputs explicit at the execution boundary")]
    pub fn position(&self,config:Arc<TimelineAccountingConfig>,entry:Vec<bool>,targets:Vec<f64>,
        hold_same_direction:bool,next_open:bool,flatten_at_close:bool,canceled:&dyn Fn()->bool)
        ->Result<TimelineExecutionInput,SignalTimelineError> {
        // Suppression follows the original input row order, before financial
        // sorting. Replaying in sorted order must not recompute this state.
        let mut last_direction=None;let mut apply=Vec::with_capacity(entry.len());
        for row in 0..entry.len() {
            if row%4096==0 && canceled() {return Err(SignalTimelineError::Canceled);}
            let target=if next_open {row.checked_sub(1).filter(|previous|entry[*previous]).map(|previous|targets[previous])}
                else {entry[row].then_some(targets[row])};
            let target=target.filter(|target|target.is_finite()).filter(|target| {
                if flatten_at_close || !hold_same_direction {return true;}
                let direction=if *target > 0.0 {1} else if *target < 0.0 {-1} else {0};
                if last_direction==Some(direction) {false} else {last_direction=Some(direction);true}
            });
            apply.push(target.is_some());
        }
        Ok(TimelineExecutionInput::Sequential {config,source:Box::new(PositionCheckpoints {
            asset:self.asset.clone(),dates:self.dates.clone(),returns:self.returns.clone(),order:self.order.clone(),
            targets,apply,next_open,flatten_at_close,
        })})
    }
}
struct PositionCheckpoints {
    asset:String,dates:Arc<Vec<String>>,returns:Arc<SessionReturnSeries>,order:Arc<Vec<usize>>,
    targets:Vec<f64>,apply:Vec<bool>,next_open:bool,flatten_at_close:bool,
}
impl OrderedCheckpointSource for PositionCheckpoints {
    fn len(&self)->usize {self.order.len()}
    fn iter(&self)->Box<dyn Iterator<Item=Result<TimelineCheckpointInput,TimelineAccountingError>>+'_> {
        Box::new(self.order.iter().map(|index| {
            let row=*index/2;let open=*index%2==0;let mut actions=Vec::new();
            if self.apply[row] && (open || self.flatten_at_close) {
                if open {
                    let target=self.targets[if self.next_open {row-1} else {row}];
                    let reason=if !self.next_open {"sealed pre-session dynamic target"} else if target>0.0 {
                        "signed decision long open"
                    } else if target<0.0 {"signed decision short open"} else {"signed decision flat open"};
                    actions.push(TimelineActionInput {action:"apply_position_decision".into(),
                        target_weights:weights(&self.asset,target),reason:Some(reason.into())});
                } else {actions.push(TimelineActionInput {action:"flatten".into(),target_weights:BTreeMap::new(),reason:Some("same-session close".into())});}
            }
            Ok(TimelineCheckpointInput {date:self.dates[row].clone(),phase:if open {"open"} else {"close"}.into(),
                returns:asset_return(&self.asset,if open {self.returns.overnight[row]} else {self.returns.intraday[row]}),actions})
        }))
    }
}

pub(super) struct MultiAssetCheckpointContext {
    assets:Arc<Vec<String>>,dates:Arc<Vec<String>>,returns:Arc<BTreeMap<String,SessionReturnSeries>>,order:Arc<Vec<usize>>,
}
pub(super) enum CalendarRecipe {
    SameSession {target_weight:f64},
    Overlay {baseline:BTreeMap<String,f64>,event:BTreeMap<String,f64>},
}
enum PortfolioRecipe {
    Scheduled(Vec<[Vec<TimelineActionInput>; 2]>),
    Calendar {entries:Vec<bool>,kind:CalendarRecipe},
    Timer {entries:Vec<bool>,restores:Vec<bool>,baseline:BTreeMap<String,f64>,event:BTreeMap<String,f64>,
        restore:BTreeMap<String,f64>,entry_phase:String,restore_phase:String},
}
impl MultiAssetCheckpointContext {
    pub fn new(assets:Vec<String>,dates:Vec<String>,returns:BTreeMap<String,SessionReturnSeries>)->Self {
        let order=Arc::new(stable_checkpoint_order(&dates));
        Self {assets:Arc::new(assets),dates:Arc::new(dates),returns:Arc::new(returns),order}
    }
    fn input(&self,config:Arc<TimelineAccountingConfig>,recipe:PortfolioRecipe)->TimelineExecutionInput {
        TimelineExecutionInput::Sequential {config,source:Box::new(PortfolioCheckpoints {
            assets:self.assets.clone(),dates:self.dates.clone(),returns:self.returns.clone(),order:self.order.clone(),recipe,
        })}
    }
    #[allow(clippy::too_many_arguments)]
    pub fn scheduled(mut self, config: Arc<TimelineAccountingConfig>, actions: Vec<[Vec<TimelineActionInput>;2]>,
        daily_close:Option<&BTreeMap<String,Vec<f64>>>) -> Result<TimelineExecutionInput,SignalTimelineError> {
        if actions.len() != self.dates.len() { return Err(SignalTimelineError::InvalidLength); }
        // The daily opening-allocation contract splits a session only when
        // an opening auction changes quantities. Otherwise mark close to close.
        if let Some(close)=daily_close {
            if actions.is_empty() {return Err(SignalTimelineError::InvalidLength)}
            // Include the first opening mark even if the account is still warming up in cash.
            Arc::make_mut(&mut self.order).retain(|&i|i==0 || i%2==1 || !actions[i/2][0].is_empty());
            for (asset,series) in Arc::make_mut(&mut self.returns) {
                let prices=close.get(asset).ok_or(SignalTimelineError::MissingAsset)?;
                if prices.len()!=actions.len(){return Err(SignalTimelineError::InvalidLength)}
                for row in 1..prices.len(){
                    if actions[row][0].is_empty(){
                        series.intraday[row]=simple_return(prices[row],prices[row-1]);
                    }
                }
            }
        }
        Ok(self.input(config,PortfolioRecipe::Scheduled(actions)))
    }
    #[allow(clippy::too_many_arguments)]
    pub fn calendar(&self,config:Arc<TimelineAccountingConfig>,parsed:&[(i32,u32,u32)],ordinal:i32,weekday:u32,
        months:&[u32],kind:CalendarRecipe,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))
        ->Result<TimelineExecutionInput,SignalTimelineError> {
        let mut entries=Vec::with_capacity(self.dates.len());
        for (row,date) in parsed.iter().enumerate() {
            if canceled() {return Err(SignalTimelineError::Canceled);}
            if row>0 && row%4096==0 {progress("checkpoint_preparation",row);}
            entries.push(month_allowed(date.1,months) && is_nth_weekday_of_month(*date,ordinal,weekday));
        }
        progress("checkpoint_preparation",self.dates.len());if canceled() {return Err(SignalTimelineError::Canceled);}
        Ok(self.input(config,PortfolioRecipe::Calendar {entries,kind}))
    }
    #[allow(clippy::too_many_arguments)]
    pub fn timer(&self,config:Arc<TimelineAccountingConfig>,baseline:BTreeMap<String,f64>,event:BTreeMap<String,f64>,
        restore:BTreeMap<String,f64>,signal:&[bool],offset:usize,entry_phase:&str,hold:usize,restore_phase:&str,
        canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize))->Result<TimelineExecutionInput,SignalTimelineError> {
        let mut entries=Vec::with_capacity(signal.len());let mut restores=Vec::with_capacity(signal.len());let mut pending=None;
        // This is the original timer state transition order, including hold=0
        // and re-entry overwriting the previous pending restoration.
        for row in 0..signal.len() {
            if canceled() {return Err(SignalTimelineError::Canceled);}
            if row>0 && row%4096==0 {progress("checkpoint_preparation",row);}
            entries.push(row>=offset && signal[row-offset]);
            restores.push(advance_reset_timer(&mut pending, row, signal[row], hold));
        }
        progress("checkpoint_preparation",self.dates.len());if canceled() {return Err(SignalTimelineError::Canceled);}
        Ok(self.input(config,PortfolioRecipe::Timer {entries,restores,baseline,event,restore,
            entry_phase:entry_phase.into(),restore_phase:restore_phase.into()}))
    }
}
/// Consume a due restore, then let this row's signal replace the next expiry.
pub(crate) fn advance_reset_timer(pending: &mut Option<usize>, row: usize, entry: bool, hold: usize) -> bool {
    let restore = *pending == Some(row);
    if restore {
        *pending = None;
    }
    if entry {
        *pending = Some(row.saturating_add(hold));
    }
    restore
}
struct PortfolioCheckpoints {
    assets:Arc<Vec<String>>,dates:Arc<Vec<String>>,returns:Arc<BTreeMap<String,SessionReturnSeries>>,order:Arc<Vec<usize>>,
    recipe:PortfolioRecipe,
}
impl OrderedCheckpointSource for PortfolioCheckpoints {
    fn len(&self)->usize {self.order.len()}
    fn iter(&self)->Box<dyn Iterator<Item=Result<TimelineCheckpointInput,TimelineAccountingError>>+'_> {
        Box::new(self.order.iter().map(|index| {
            let row=*index/2;let open=*index%2==0;let phase=if open {"open"} else {"close"};
            let returns=self.assets.iter().map(|asset| {
                let series=&self.returns[asset];(asset.clone(),if open {series.overnight[row]} else {series.intraday[row]})
            }).collect();
            let mut actions=Vec::new();
            let mut set_weights=|target:&BTreeMap<String,f64>,reason:&str|actions.push(TimelineActionInput {
                action:"set_target_weights".into(),target_weights:target.clone(),reason:Some(reason.into()),
            });
            match &self.recipe {
                PortfolioRecipe::Scheduled(plan) => actions.extend_from_slice(&plan[row][usize::from(!open)]),
                PortfolioRecipe::Calendar {entries,kind}=>match kind {
                    CalendarRecipe::SameSession {target_weight}=>{
                        if entries[row] {actions.push(TimelineActionInput {
                            action:if open {"enter"} else {"exit"}.into(),
                            target_weights:if open {weights(&self.assets[0],*target_weight)} else {BTreeMap::new()},
                            reason:Some(if open {"calendar same-session open entry"} else {"calendar same-session close exit"}.into()),
                        });}
                    },
                    CalendarRecipe::Overlay {baseline,event}=>{
                        if open {set_weights(baseline,"session open: restore baseline");
                            if entries[row] {set_weights(event,"event open: enter overlay");}}
                        else if entries[row] {set_weights(baseline,"event close: restore baseline");}
                    },
                },
                PortfolioRecipe::Timer {entries,restores,baseline,event,restore,entry_phase,restore_phase}=>{
                    if row==0 && !baseline.is_empty() && phase==entry_phase {set_weights(baseline,"baseline first session");}
                    if entries[row] && phase==entry_phase {set_weights(event,"reset timer entry");}
                    if restores[row] && phase==restore_phase {set_weights(restore,"reset timer restore");}
                },
            }
            Ok(TimelineCheckpointInput {date:self.dates[row].clone(),phase:phase.into(),returns,actions})
        }))
    }
}

#[test]
fn reset_timer_reentry_replaces_expiry_without_peeking_at_later_signals() {
    let flags = [false, true, false, true, false, false, false, false];
    let mut pending = None;
    let restores: Vec<_> = flags.into_iter().enumerate()
        .filter_map(|(row, signal)| advance_reset_timer(&mut pending, row, signal, 3).then_some(row))
        .collect();
    assert_eq!(restores, [6]);
    assert_eq!(pending, None);
}
