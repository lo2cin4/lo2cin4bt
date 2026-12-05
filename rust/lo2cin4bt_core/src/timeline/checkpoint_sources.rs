use super::*;

/// Internal immutable, repeatable input recipe. Implementations must yield the
/// same checkpoints on every traversal, in stable financial execution order.
pub(crate) trait OrderedCheckpointSource {
    fn len(&self)->usize;
    fn iter(&self)->Box<dyn Iterator<Item=Result<TimelineCheckpointInput,TimelineAccountingError>>+'_>;
}
#[expect(clippy::large_enum_variant, reason = "Keep materialized and streamed route payloads owned by the existing transfer boundary")]
pub(crate) enum TimelineExecutionInput {
    Materialized(TimelineAccountingInput),
    Sequential {config:std::sync::Arc<TimelineAccountingConfig>,source:Box<dyn OrderedCheckpointSource>},
}
impl From<TimelineAccountingInput> for TimelineExecutionInput {
    fn from(input:TimelineAccountingInput)->Self {Self::Materialized(input)}
}
impl TimelineExecutionInput {
    pub fn config(&self)->&TimelineAccountingConfig {
        match self {Self::Materialized(input)=>&input.config,Self::Sequential {config,..}=>config}
    }
    pub fn len(&self)->usize {
        match self {Self::Materialized(input)=>input.checkpoints.len(),Self::Sequential {source,..}=>source.len()}
    }
    pub fn run(self,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),
        sink:&mut dyn FnMut(TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)
        ->Result<TimelineKernelSummary,TimelineAccountingError> {
        self.run_with_ledger_mode(canceled,progress,sink,false)
    }
    pub fn run_staged(self,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),
        sink:&mut dyn FnMut(TimelineCheckpointEvent)->Result<(),TimelineAccountingError>)
        ->Result<TimelineKernelSummary,TimelineAccountingError> {
        self.run_with_ledger_mode(canceled,progress,sink,true)
    }
    fn run_with_ledger_mode(self,canceled:&dyn Fn()->bool,progress:&dyn Fn(&str,usize),
        sink:&mut dyn FnMut(TimelineCheckpointEvent)->Result<(),TimelineAccountingError>,staged_ledger:bool)
        ->Result<TimelineKernelSummary,TimelineAccountingError> {
        match self {
            Self::Materialized(input)=>run_timeline_kernel_with_sink_mode(input,canceled,progress,sink,staged_ledger),
            Self::Sequential {config,source}=>{
                if canceled() {return Err(TimelineAccountingError::Canceled);}
                validate_config(&config)?;
                let total=source.len();if total==0 {return Err(TimelineAccountingError::EmptyCheckpoints);}
                let mut previous=None;let mut count=0;
                for checkpoint in source.iter() {
                    if canceled() {return Err(TimelineAccountingError::Canceled);}
                    let checkpoint=checkpoint?;
                    validate_checkpoint(&checkpoint,&config)?;
                    let key=(checkpoint.date.clone(),phase_rank(&checkpoint.phase)?);
                    if previous.as_ref().is_some_and(|previous|previous>&key) {
                        return Err(TimelineAccountingError::InvalidCheckpointSource("checkpoint source is not ordered".into()));
                    }
                    previous=Some(key);count+=1;
                    if count>total {return Err(TimelineAccountingError::InvalidCheckpointSource("checkpoint source count differs".into()));}
                    if count%4096==0 || count==total {
                        progress("checkpoint_validation",count);
                        if canceled() {return Err(TimelineAccountingError::Canceled);}
                    }
                }
                if count!=total {return Err(TimelineAccountingError::InvalidCheckpointSource("checkpoint source count differs".into()));}
                execute_validated_checkpoints(config,total,source.iter(),canceled,progress,sink,staged_ledger)
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;
    use std::rc::Rc;
    struct CountedSource {count:usize,declared:usize,invalid_last:bool,descending:bool,reads:Rc<Cell<usize>>}
    #[test]
    fn sequential_candidates_retain_one_immutable_config_through_execution() {
        let config=std::sync::Arc::new(TimelineAccountingConfig::default());
        let mut outputs=Vec::new();
        for _ in 0..2 {
            let input=TimelineExecutionInput::Sequential {config:config.clone(),source:Box::new(CountedSource {
                count:1,declared:1,invalid_last:false,descending:false,reads:Rc::new(Cell::new(0)),
            })};
            match &input {
                TimelineExecutionInput::Sequential {config:retained,..}=>assert!(std::sync::Arc::ptr_eq(&config,retained)),
                _=>unreachable!(),
            }
            let result=input.run(&||false,&|_,_|{},&mut |_|Ok(())).unwrap();
            assert!(std::sync::Arc::ptr_eq(&config,&result.config));
            outputs.push(result.final_equity);
        }
        assert_eq!(outputs,vec![config.starting_equity;2],"candidate accounts must start independently");
        assert_eq!(std::sync::Arc::strong_count(&config),1,"completed candidates retained config owners");
    }
    impl OrderedCheckpointSource for CountedSource {
        fn len(&self)->usize {self.declared}
        fn iter(&self)->Box<dyn Iterator<Item=Result<TimelineCheckpointInput,TimelineAccountingError>>+'_> {
            Box::new((0..self.count).map(|index| {
                self.reads.set(self.reads.get()+1);
                Ok(TimelineCheckpointInput {date:if self.descending && index==0 {"2024-01-03"} else {"2024-01-02"}.into(),
                    phase:if self.invalid_last && index+1==self.count {"bad"} else {"open"}.into(),
                    returns:BTreeMap::new(),actions:Vec::new()})
            }))
        }
    }
    #[test]
    fn complete_preflight_then_execution_requests_only_consumed_checkpoints() {
        let reads=Rc::new(Cell::new(0));let canceled=Cell::new(false);
        let input=TimelineExecutionInput::Sequential {config:Default::default(),source:Box::new(CountedSource {
            count:8193,declared:8193,invalid_last:false,descending:false,reads:reads.clone(),
        })};
        let error=input.run(&||canceled.get(),&|_,_|{},&mut |_| {
            assert_eq!(reads.get(),8194,"execution eagerly constructed future checkpoints");
            canceled.set(true);Ok(())
        }).unwrap_err();
        assert_eq!(error,TimelineAccountingError::Canceled);assert_eq!(reads.get(),8194);
    }
    #[test]
    fn late_invalid_or_wrong_count_or_order_never_starts_financial_execution() {
        for (invalid_last,descending,declared) in [(true,false,3),(false,true,3),(false,false,2),(false,false,4)] {
            let input=TimelineExecutionInput::Sequential {config:Default::default(),source:Box::new(CountedSource {
                count:3,declared,invalid_last,descending,reads:Rc::new(Cell::new(0)),
            })};
            assert!(input.run(&||false,&|_,_|{},&mut |_|panic!("invalid source must fail before execution")).is_err());
        }
    }
}
