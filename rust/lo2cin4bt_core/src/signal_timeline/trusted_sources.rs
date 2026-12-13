use super::*;
use crate::result_validator::{JsonLinesResultRows,ResultRowSource,SliceResultRows};
use crate::timeline::event_sources::{TimelineEventSource,SliceTimelineEvents};

pub(crate) struct TrustedTimelineView<'a> {
    pub events:&'a dyn TimelineEventSource,
    pub rebalance_audit:&'a dyn ResultRowSource,
    pub rebalance_trades:&'a dyn ResultRowSource,
}

#[derive(Debug,Clone)]
pub(crate) enum TrustedSignalTimeline {
    Inline {events:Vec<TimelineCheckpointEvent>,rebalance_audit:Vec<BTreeMap<String,Value>>,
        rebalance_trades:Vec<BTreeMap<String,Value>>},
    Staged(std::sync::Arc<OwnedTrustedSources>),
}

#[derive(Debug)]
pub(crate) struct OwnedTrustedSources {
    pub events:JsonLinesResultRows,
    action_events:JsonLinesResultRows,
    pub rebalance_audit:JsonLinesResultRows,
    pub rebalance_trades:JsonLinesResultRows,
    _owner:tempfile::TempDir,
}
impl TrustedSignalTimeline {
    pub(crate) fn with_sources<T>(&self,read:impl FnOnce(TrustedTimelineView<'_>)->T)->T {
        match self {
            Self::Inline {events,rebalance_audit,rebalance_trades}=>read(TrustedTimelineView {
                events:&SliceTimelineEvents(events),rebalance_audit:&SliceResultRows(rebalance_audit),
                rebalance_trades:&SliceResultRows(rebalance_trades),
            }),
            Self::Staged(sources)=>{
                let events=crate::timeline::event_sources::IndexedTimelineEvents {full:&sources.events,actions:&sources.action_events};
                read(TrustedTimelineView {events:&events,rebalance_audit:&sources.rebalance_audit,rebalance_trades:&sources.rebalance_trades})
            },
        }
    }
    pub(super) fn retain_staged(mut events:JsonLinesResultRows,mut action_events:JsonLinesResultRows,mut rebalance_audit:JsonLinesResultRows,
        mut rebalance_trades:JsonLinesResultRows)->Result<Self,SignalTimelineError> {
        let directory=events.path.parent().ok_or_else(||SignalTimelineError::ArtifactExport("event source has no directory".into()))?.to_path_buf();
        for source in [&action_events,&rebalance_audit,&rebalance_trades] {
            if source.path.parent()!=Some(directory.as_path()) {
                return Err(SignalTimelineError::ArtifactExport("trusted sources have different owners".into()));
            }
        }
        // The scratch owner can disappear before the last reader. Place a new
        // exclusive lease beside that owner so the transfer never crosses volumes.
        let parent = directory.parent().and_then(|owner|owner.parent())
            .ok_or_else(||SignalTimelineError::ArtifactExport("trusted spool has no owner".into()))?;
        let lease = tempfile::Builder::new().prefix("lo2cin4bt-trusted-").tempdir_in(parent)
            .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
        let target = lease.path().join("spool");
        fs::rename(&directory,&target).map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
        for source in [&mut events,&mut action_events,&mut rebalance_audit,&mut rebalance_trades] {
            source.rebase_after_directory_move(&directory,&target)
                .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
        }
        Ok(Self::Staged(std::sync::Arc::new(OwnedTrustedSources {events,action_events,rebalance_audit,rebalance_trades,_owner:lease})))
    }
}
