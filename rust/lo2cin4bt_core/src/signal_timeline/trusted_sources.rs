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
    temporary_root:Option<PathBuf>,
}
impl Drop for OwnedTrustedSources {
    fn drop(&mut self) {
        if let Some(root) = &self.temporary_root {
            // Only the exclusively created non-Company temporary holding area
            // belongs to this owner. Company recovery entries remain durable.
            if let Ok(path) = root.canonicalize() {
                let inside_company = match PathBuf::from("C:/Company").canonicalize() {
                    Ok(company) => path.starts_with(company),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => false,
                    Err(_) => true,
                };
                if !inside_company {
                    let _ = fs::remove_dir_all(path);
                }
            }
        }
    }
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
        let recovered = recover_failed_artifact_stage_if_root_exists(
            &directory,
            std::path::Path::new("C:/Company"),
        )
        .map_err(SignalTimelineError::ArtifactExport)?;
        let (target,temporary_root)=if let Some(target)=recovered {(target,None)} else {
            let stamp=std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)
                .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?.as_nanos();
            let root=std::env::temp_dir().join(format!("lo2cin4bt-trusted-{}-{stamp}",std::process::id()));
            fs::create_dir(&root).map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
            let target=root.join("spool");
            fs::rename(&directory,&target).map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
            (target,Some(root))
        };
        for source in [&mut events,&mut action_events,&mut rebalance_audit,&mut rebalance_trades] {
            source.rebase_after_directory_move(&directory,&target)
                .map_err(|error|SignalTimelineError::ArtifactExport(error.to_string()))?;
        }
        Ok(Self::Staged(std::sync::Arc::new(OwnedTrustedSources {events,action_events,rebalance_audit,rebalance_trades,temporary_root})))
    }
}
