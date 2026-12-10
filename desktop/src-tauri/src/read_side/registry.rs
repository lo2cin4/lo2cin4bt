use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use serde_json::{json, value::RawValue, Value};

use super::filesystem::{
    directory, file_generation, ordered_directory, read, safe_directory, DirectoryChanges,
    Generation,
};
use super::{decode, exact_json_numbers, relative_path, valid_run_id};
use crate::gateway::GatewayResponse;

#[derive(Clone, Copy)]
pub(super) enum View {
    Metrics,
    Wfa,
    Stat,
    Command,
}

#[derive(Serialize)]
#[serde(untagged)]
pub(super) enum Snapshot {
    Metrics(Arc<RawValue>),
    Wfa(Vec<Arc<RawValue>>),
    Stat(Vec<Arc<RawValue>>),
    Command(CommandProjection),
}

#[derive(Clone, Serialize)]
pub(crate) struct CommandProjection {
    successful_runs: Arc<RawValue>,
    #[serde(flatten)]
    metadata: Value,
}

impl CommandProjection {
    pub(crate) fn merge_live(&mut self, live: &Value) -> Option<()> {
        if !live["active_batches"].is_array()
            || !live["resource_snapshot"].is_object()
            || !live["rust_batch_services"].is_object()
        {
            return None;
        }
        for name in [
            "server_session_id",
            "server_started_at",
            "rust_batch_services",
            "active_batches",
        ] {
            self.metadata[name] = live.get(name)?.clone();
        }
        for name in ["cpu_count", "scheduler_capacity", "active_batch_count"] {
            self.metadata["resource_snapshot"][name] = live["resource_snapshot"].get(name)?.clone();
        }
        Some(())
    }
}

#[derive(Default)]
pub(super) struct Registry {
    rows: HashMap<String, (Generation, Value)>,
    projections: ProjectionCache,
    metrics: Option<MetricsCache>,
    command: Option<Watched<CommandProjection>>,
    wfa: Option<Watched<Bytes>>,
}

struct Watched<T> {
    repo: PathBuf,
    changes: DirectoryChanges,
    value: T,
}

impl<T: Clone> Watched<T> {
    fn get(&self, repo: &Path) -> Option<T> {
        (self.repo == repo && self.changes.clean()).then(|| self.value.clone())
    }
}

struct MetricsCache {
    repo: PathBuf,
    entries: Vec<(String, Generation)>,
    watched: Vec<(PathBuf, Option<DirectoryEntries>)>,
    value: Arc<RawValue>,
    bytes: Bytes,
    changes: Option<DirectoryChanges>,
}

fn directory_stamp(path: &Path) -> Option<Option<DirectoryEntries>> {
    match path.symlink_metadata() {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Some(None),
        Ok(_) => {
            safe_directory(path)?;
            Some(Some(directory(path)?))
        }
        Err(_) => None,
    }
}

impl MetricsCache {
    fn matches(&self, repo: &Path, entries: &[(String, Generation)]) -> bool {
        self.repo == repo
            && self.entries == entries
            && read_parallel(&self.watched, &|batch| {
                batch
                    .iter()
                    .all(|(path, stamp)| directory_stamp(path).as_ref() == Some(stamp))
                    .then(Vec::<()>::new)
            })
            .is_some()
    }
}

impl Registry {
    pub(super) fn stat_runs(&mut self, repo: &Path) -> Option<GatewayResponse> {
        let Snapshot::Stat(rows) = self.get(repo, View::Stat)? else {
            return None;
        };
        let rows = rows.iter().map(|row| super::ordered_json::compact_pydantic(row.get()))
            .collect::<Option<Vec<_>>>()?;
        let body = Bytes::from(format!("[{}]", rows.join(",")));
        Some(super::native_response(hyper::StatusCode::OK, body))
    }

    pub(super) fn warm_metrics_bytes(&self, repo: &Path) -> Option<Bytes> {
        let cached = self.metrics.as_ref()?;
        (cached.repo == repo && cached.changes.as_ref().is_some_and(DirectoryChanges::clean))
            .then(|| cached.bytes.clone())
    }

    pub(super) fn metrics_bytes(&mut self, repo: &Path) -> Option<Bytes> {
        self.get(repo, View::Metrics)?;
        Some(self.metrics.as_ref()?.bytes.clone())
    }

    pub(super) fn command(&mut self, repo: &Path) -> Option<CommandProjection> {
        if let Some(value) = self.command.as_ref().and_then(|cached| cached.get(repo)) {
            return Some(value);
        }
        self.command = None;
        let changes = DirectoryChanges::watch(repo);
        let Snapshot::Command(value) = self.get(repo, View::Command)? else {
            return None;
        };
        if let Some(changes) = changes {
            self.command = Some(Watched {
                repo: repo.to_owned(),
                changes,
                value: value.clone(),
            });
        }
        Some(value)
    }

    pub(super) fn wfa_bytes(&mut self, repo: &Path) -> Option<Bytes> {
        if let Some(value) = self.wfa.as_ref().and_then(|cached| cached.get(repo)) {
            return Some(value);
        }
        self.wfa = None;
        let changes = DirectoryChanges::watch(repo);
        let value = Bytes::from(serde_json::to_vec(&self.get(repo, View::Wfa)?).ok()?);
        if let Some(changes) = changes {
            self.wfa = Some(Watched {
                repo: repo.to_owned(),
                changes,
                value: value.clone(),
            });
        }
        Some(value)
    }

    pub(super) fn get(&mut self, repo: &Path, kind: View) -> Option<Snapshot> {
        if matches!(kind, View::Metrics) {
            if let Some(cached) = &self.metrics {
                if cached.repo == repo
                    && cached.changes.as_ref().is_some_and(DirectoryChanges::clean)
                {
                    return Some(Snapshot::Metrics(Arc::clone(&cached.value)));
                }
            }
        }
        let root = repo.join("outputs/app");
        let registry = root.join("run_registry");
        let packages = root.join("result_packages");
        if matches!(kind, View::Stat) {
            for path in [repo, root.parent()?, &root, &registry] {
                if path.symlink_metadata().is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound) {
                    return Some(Snapshot::Stat(Vec::new()));
                }
                safe_directory(path)?;
            }
        }
        for path in [repo, root.parent()?, &root, &registry, &packages] {
            if matches!(kind, View::Command) && path != packages
                && path.symlink_metadata().is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                return command(&[], Vec::new()).map(Snapshot::Command);
            }
            if matches!(kind, View::Command | View::Stat) && path == packages
                && path.symlink_metadata().is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound)
            {
                continue;
            }
            safe_directory(path)?;
        }
        // Arm before reading evidence so a concurrent update during refresh
        // invalidates the new entry as well.
        let changes = match kind {
            View::Metrics => DirectoryChanges::watch(repo),
            _ => None,
        };
        let entries = registry_entries(&registry)?;
        if matches!(kind, View::Metrics) {
            if let Some(cached) = &self.metrics {
                if cached.changes.is_none() && cached.matches(repo, &entries) {
                    return Some(Snapshot::Metrics(Arc::clone(&cached.value)));
                }
            }
            self.metrics = None;
        }
        let names: HashSet<_> = entries.iter().map(|(name, _)| name).collect();
        self.rows.retain(|name, _| names.contains(name));
        let changed: Vec<_> = entries
            .iter()
            .filter(|(name, generation)| {
                self.rows.get(name).is_none_or(|(old, _)| old != generation)
            })
            .collect();
        let refreshed = read_parallel(&changed, &|batch| {
            batch
                .iter()
                .map(|(name, generation)| {
                    let raw = read(&root, &registry.join(name), *generation)?;
                    let row = decode(raw.strip_prefix(b"\xef\xbb\xbf").unwrap_or(&raw))?;
                    Some((name.clone(), (*generation, row)))
                })
                .collect()
        })?;
        self.rows.extend(refreshed);
        let mut rows = Vec::new();
        for (name, _) in &entries {
            let row = &self.rows.get(name)?.1;
            let Some(run) = row["run_id"].as_str() else {
                if !row["run_id"].is_null() {
                    return None;
                }
                continue;
            };
            if run.is_empty() {
                continue;
            }
            if !valid_run_id(run) || name.strip_suffix(".json")? != run {
                return None;
            }
            let module = canonical_module(row.get("module"))?;
            match kind {
                View::Metrics if module != "autorunner" => continue,
                View::Wfa if module != "validation_workflow" => continue,
                View::Stat if module != "statanalyser" => continue,
                _ => {}
            }
            rows.push((py_string(row.get("created_at"), "")?, row, module));
        }
        rows.sort_by(|a, b| b.0.cmp(a.0));
        if matches!(kind, View::Stat) && rows.windows(2).any(|pair| pair[0].0 == pair[1].0) {
            // Python preserves the native glob order for equal timestamps.
            return None;
        }
        rows.truncate(100);

        let jobs = projection_jobs(&rows, kind)?;
        let mut shared = HashMap::from([
            (
                registry.clone(),
                entries
                    .iter()
                    .map(|(name, stamp)| (name.clone(), Some(*stamp)))
                    .collect(),
            ),
            (packages.clone(), directory_stamp(&packages)?.unwrap_or_default()),
        ]);
        // Each reader can use the same directory generation snapshot for
        // projection files. Probe still verifies each path's ancestry.
        let projection_kinds: &[_] = match kind {
            View::Metrics => &["metrics"],
            View::Wfa => &["wfa"],
            View::Stat => &["stat"],
            View::Command => &["decorated", "wfa"],
        };
        for kind in projection_kinds {
            let path = root.join("read_side").join(kind);
            if let Some(Some(stamp)) = directory_stamp(&path) {
                shared.insert(path, stamp);
            }
        }
        if self.projections.len() >= 512 {
            self.projections.clear();
        }
        let completed = read_parallel(&jobs, &|batch| {
            let mut reader = ProjectedRows {
                cache: &self.projections,
                root: &root,
                repo,
                probe: Probe {
                    shared: &shared,
                    directories: HashMap::new(),
                    safe_parents: HashSet::new(),
                },
                refreshed: HashMap::new(),
            };
            let results = batch
                .iter()
                .map(|job| reader.load(job, &packages))
                .collect::<Option<Vec<_>>>()?;
            Some(vec![(results, reader.refreshed, reader.probe.directories)])
        })?;
        let mut selected = Vec::new();
        let mut watched = HashMap::new();
        for (results, refreshed, directories) in completed {
            selected.extend(results.into_iter().flatten());
            self.projections.extend(refreshed);
            if matches!(kind, View::Metrics) {
                for (path, stamp) in directories {
                    if let Some(previous) = watched.insert(path, Some(stamp.clone())) {
                        if previous.as_ref() != Some(&stamp) {
                            return None;
                        }
                    }
                }
            }
        }
        let result = match kind {
            View::Metrics => {
                let value = group_metrics(
                    selected
                        .iter()
                        .map(|body| serde_json::from_str(body.get()).ok())
                        .collect::<Option<Vec<_>>>()?,
                )?;
                for path in [
                    root.join("artifact_manifests"),
                    root.join("run_snapshots"),
                    root.join("read_side/metrics"),
                    packages,
                ] {
                    if !watched.contains_key(&path) {
                        watched.insert(
                            path.clone(),
                            match shared.get(&path) {
                                Some(stamp) => Some(stamp.clone()),
                                None => directory_stamp(&path)?,
                            },
                        );
                    }
                }
                // Missing dependencies can later appear without touching their
                // projection files. Track all of their parent directories too.
                for job in &jobs {
                    let projection = &self
                        .projections
                        .get(
                            &root
                                .join("read_side/metrics")
                                .join(format!("{}.json", job.run)),
                        )?
                        .1;
                    for (path, expected) in &projection.files {
                        let parent = path.parent()?;
                        if parent != registry && !watched.contains_key(parent) {
                            let stamp = directory_stamp(parent)?;
                            if stamp.is_some() || expected.is_some() {
                                return None;
                            }
                            watched.insert(parent.to_owned(), stamp);
                        }
                    }
                }
                let value: Arc<RawValue> = Arc::from(serde_json::value::to_raw_value(&value).ok()?);
                let bytes = Bytes::copy_from_slice(value.get().as_bytes());
                if registry_entries(&registry)? != entries {
                    return None;
                }
                self.metrics = Some(MetricsCache {
                    repo: repo.to_owned(),
                    entries,
                    watched: watched.into_iter().collect(),
                    value: Arc::clone(&value),
                    bytes,
                    changes,
                });
                return Some(Snapshot::Metrics(value));
            }
            View::Wfa => Snapshot::Wfa(selected),
            View::Stat => Snapshot::Stat(selected),
            View::Command => Snapshot::Command(command(&rows, selected)?),
        };
        if registry_entries(&registry)? != entries {
            return None;
        }
        Some(result)
    }
}

fn read_parallel<T: Sync, U: Send>(
    jobs: &[T],
    read_batch: &(impl Fn(&[T]) -> Option<Vec<U>> + Sync),
) -> Option<Vec<U>> {
    if jobs.len() < 16 {
        return read_batch(jobs);
    }
    let workers = std::thread::available_parallelism()
        .map_or(1, usize::from)
        .min(8);
    std::thread::scope(|scope| {
        let threads = jobs
            .chunks(jobs.len().div_ceil(workers))
            .map(|batch| {
                std::thread::Builder::new()
                    .spawn_scoped(scope, move || read_batch(batch))
                    .ok()
            })
            .collect::<Option<Vec<_>>>()?;
        let mut results = Vec::new();
        for thread in threads {
            results.extend(thread.join().ok()??);
        }
        Some(results)
    })
}

type RegistryRow<'a> = (&'a str, &'a Value, String);

struct ProjectionJob<'a> {
    run: &'a str,
    kind: View,
    wfa: bool,
    composition: Option<&'a Value>,
}

fn projection_jobs<'a>(rows: &[RegistryRow<'a>], kind: View) -> Option<Vec<ProjectionJob<'a>>> {
    let mut jobs = Vec::new();
    for (_, row, module) in rows {
        let status = row["status"].as_str().unwrap_or("");
        let eligible = match kind {
            View::Metrics => {
                matches!(status, "completed" | "partial")
                    && !py_string(Some(&row["config_filename"]), "None")?
                        .trim()
                        .is_empty()
                    && !hidden_sample(row)?
            }
            View::Wfa => matches!(status, "completed" | "partial" | "failed"),
            View::Stat => matches!(status, "completed" | "partial"),
            View::Command => status == "completed",
        };
        if eligible {
            jobs.push(ProjectionJob {
                run: row["run_id"].as_str()?,
                kind,
                wfa: module == "validation_workflow",
                composition: (module == "composition").then_some(row),
            });
        }
    }
    Some(jobs)
}

type ProjectionCache = HashMap<PathBuf, (Generation, Arc<Projection>)>;

struct ProjectedRows<'a> {
    cache: &'a ProjectionCache,
    root: &'a Path,
    repo: &'a Path,
    probe: Probe<'a>,
    refreshed: ProjectionCache,
}

impl ProjectedRows<'_> {
    fn load(&mut self, job: &ProjectionJob<'_>, packages: &Path) -> Option<Option<Arc<RawValue>>> {
        let run = job.run;
        match job.kind {
            View::Metrics => Some(Some(self.get("metrics", run)
                .or_else(|| self.package_projection("metrics", run, packages))?)),
            View::Wfa => {
                if self
                    .probe
                    .generation(self.repo, &packages.join(format!("{run}.json")))?
                    .is_none()
                {
                    return Some(None);
                }
                let body = self.get("wfa", run).or_else(|| self.package_projection("wfa", run, packages))?;
                Some((body.get() != "null").then_some(body))
            }
            View::Stat => {
                let body = self.get("stat", run)?;
                Some((body.get() != "null").then_some(body))
            }
            View::Command => {
                if job.wfa {
                    if let Some(body) = self.get("wfa", run).or_else(|| self.package_projection("wfa", run, packages)).filter(|raw| raw.get() != "null") {
                        return Some(Some(body));
                    }
                }
                let body = self.get("decorated", run).or_else(|| {
                    self.package_projection("decorated", run, packages)
                        .or_else(|| self.composition_summary(run, job.composition?, packages))
                })?;
                Some(Some(body))
            }
        }
    }

    fn package_projection(&mut self, kind: &str, run: &str, packages: &Path) -> Option<Arc<RawValue>> {
        let commit = packages.join(format!("{run}.json"));
        let mut evidence = Vec::new();
        let stamp = super::series::track(self.root, &commit, &mut evidence)?;
        let package = super::manifest(&read(self.root, &commit, stamp)?, run)?;
        package.registry_commit_hash.as_ref()?;
        super::track_registry_commit(self.root, run, &package, &mut evidence)?;
        let path = self.root.join("read_side").join(kind).join(format!("{run}.json"));
        let stamp = super::series::track(self.root, &path, &mut evidence)?;
        let value = super::metrics::verified_json(self.root, &path, stamp, &package)?;
        if value["schema_version"] != "desktop_run_projection.v1" || value["run_id"] != run
            || value["kind"] != kind || value["value"]["run_id"] != run
            || value["evidence"] != "result_package"
            || !super::series::unchanged(self.root, &evidence) {
            return None;
        }
        let body = Arc::from(serde_json::value::to_raw_value(&value["value"]).ok()?);
        let projection = Projection {
            files: evidence.into_iter().map(|(path, stamp)| (path, stamp.map(Generation::wire))).collect(),
            body: Arc::clone(&body),
        };
        self.refreshed.insert(path, (stamp, Arc::new(projection)));
        Some(body)
    }

    fn composition_summary(
        &mut self, run: &str, row: &Value, packages: &Path,
    ) -> Option<Arc<RawValue>> {
        let snapshot = self.root.join("run_snapshots").join(run);
        for file in ["run_snapshot.json", "strategy_run.json"] {
            if self.probe.stamp(self.repo, &snapshot.join(file))?.is_some() {
                return None;
            }
        }
        let path = packages.join(format!("{run}.json"));
        let stamp = self.probe.stamp(self.repo, &path)??;
        let package = super::manifest(&read(self.root, &path, stamp)?, run)?;
        if !matches!(package.workflow.as_str(), "strategy_composition" | "strategy_composition_analysis") {
            return None;
        }
        let path = self.root.join("run_registry").join(format!("{run}.json"));
        let registry_path = crate::catalog::display_path(&path).ok()?;
        let value = composition_registry_row(run, row, registry_path.to_str()?)?;
        Some(Arc::from(serde_json::value::to_raw_value(&value).ok()?))
    }

    fn get(&mut self, kind: &str, run: &str) -> Option<Arc<RawValue>> {
        let path = self
            .root
            .join("read_side")
            .join(kind)
            .join(format!("{run}.json"));
        let stamp = self.probe.stamp(self.repo, &path)??;
        let value = match self.cache.get(&path) {
            Some((old, value)) if *old == stamp => Arc::clone(value),
            _ => {
                let raw = read(self.root, &path, stamp)?;
                exact_json_numbers(&raw)?;
                let projection = Arc::new(Projection::parse(self.repo, &raw, kind, run)?);
                self.refreshed
                    .insert(path, (stamp, Arc::clone(&projection)));
                projection
            }
        };
        for (path, generation) in &value.files {
            if self.probe.generation(self.repo, path)? != *generation {
                return None;
            }
        }
        Some(value.body.clone())
    }
}

// Matches the legacy Run Center label for a composition with no strategy or
// dataloader snapshot. Other historical entries still use their projections.
fn composition_registry_row(run: &str, row: &Value, registry_path: &str) -> Option<Value> {
    static ASSET: std::sync::LazyLock<regex::Regex> = std::sync::LazyLock::new(|| {
        regex::Regex::new(r"(?:^|[^a-z0-9])(spy|qqq|btc|eth|aapl|msft|nvda)(?:[^a-z0-9]|$)").unwrap()
    });
    let (date, id) = run.split_once('_')?;
    if date.len() != 8 || !date.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let id: String = id.chars().take_while(char::is_ascii_alphanumeric).take(6).collect();
    if id.is_empty() {
        return None;
    }
    let id = id.to_ascii_lowercase();
    let text = format!("{} {}",
        py_string(row.get("config_filename"), "None")?,
        py_string(row.get("semantic_label"), "None")?).to_lowercase();
    let asset = ASSET.captures(&text).and_then(|capture|capture.get(1))
        .map_or_else(||"ASSET".to_owned(),|matched|matched.as_str().to_ascii_uppercase());
    let factors: Vec<_> = [
        ("calendar","CALENDAR","Calendar"), ("breadth","Breadth","Breadth"),
        ("vix","VIX","VIX"), ("price","PRICE","Price"),
    ].into_iter().filter(|(keyword,_,_)|text.contains(keyword)).collect();
    let (factor_slug,factor_display) = if factors.is_empty() {
        ("FACTOR".to_owned(),"Factor".to_owned())
    } else {
        (factors.iter().map(|(_,slug,_)|*slug).collect::<Vec<_>>().join("-"),
            factors.iter().map(|(_,_,name)|*name).collect::<Vec<_>>().join(" + "))
    };
    let (strategy_slug,strategy_display) = if text.contains("calendar") {
        ("calendar-event","Calendar Event")
    } else if text.contains("ma-cross") || text.contains("macross") {
        ("ma-cross","MA Cross")
    } else if text.contains("threshold") && text.contains("hold-reset") {
        ("threshold-hold-reset","Threshold Hold Reset")
    } else if text.contains("hold-reset") {
        ("hold-reset","Hold Reset")
    } else if text.contains("threshold") {
        ("threshold","Threshold")
    } else {
        ("strategy","Strategy")
    };
    let (mode,mode_display) = if text.contains("matrix") || text.contains("sweep") {
        ("matrix","Parameter Matrix")
    } else {
        ("single","Single Backtest")
    };
    let displayed_date = format!("{}-{}-{}",&date[..4],&date[4..6],&date[6..]);
    let display = format!("{displayed_date} | {asset} | {strategy_display} | {mode_display} | run {id}");
    let mut result = json!({
        "module":"composition","registry_path":registry_path,"primary_artifact_name":null,
        "display_label":display,"selector_label":display,"module_display":"Composition",
        "canonical_stem":format!("composition_{date}_{asset}_{factor_slug}_{strategy_slug}_{mode}_{id}"),
        "identity":{"workflow":"composition","date":date,"asset":asset,"factor_slug":factor_slug,
            "factor_display":factor_display,"strategy_slug":strategy_slug,"strategy_display":strategy_display,
            "concept_display":"","mode":mode,"short_id":id},
        "label_badges":if row["is_default"] == true {json!(["Default"])} else {json!([])},
        "is_default":row["is_default"] == true,"is_legacy_result":false,"has_incomplete_strategy_labels":false,
        "metadata_complete":matches!(py_string(row.get("run_type"),"")?.trim().to_ascii_lowercase().as_str(),"production"|"test"),
        "warning_count":row.get("warning_count").cloned().unwrap_or(json!(0)),
        "error_count":row.get("error_count").cloned().unwrap_or(json!(0)),
    });
    for field in [
        "run_id","entrypoint","owner_type","server_session_id","owner_pid","owner_process_started_at","status",
        "created_at","completed_at","config_filename","symbol","execution_stream_id","decision_stream_id",
        "execution_bar_spec","strategy_mode","semantic_label","run_type","data_lineage_manifest_path","lineage_status",
    ] {
        result[field] = row[field].clone();
    }
    Some(result)
}

struct Projection {
    files: Vec<(PathBuf, Option<[u64; 6]>)>,
    body: Arc<RawValue>,
}

impl Projection {
    fn parse(repo: &Path, raw: &[u8], kind: &str, run: &str) -> Option<Self> {
        #[derive(Deserialize)]
        struct Stored<'a> {
            schema_version: &'a str,
            kind: &'a str,
            run_id: &'a str,
            files: HashMap<String, Option<[u64; 6]>>,
            value: &'a RawValue,
        }
        #[derive(Deserialize)]
        struct Identity<'a> {
            run_id: &'a str,
        }
        let value: Stored<'_> = serde_json::from_slice(raw).ok()?;
        if value.schema_version != "desktop_run_projection.v1"
            || value.kind != kind
            || value.run_id != run
        {
            return None;
        }
        if !matches!(kind, "wfa" | "stat") || value.value.get() != "null" {
            let identity: Identity<'_> = serde_json::from_str(value.value.get()).ok()?;
            if identity.run_id != run {
                return None;
            }
        }
        let files = value.files;
        for path in [
            format!("outputs/app/run_registry/{run}.json"),
            format!("outputs/app/result_packages/{run}.json"),
        ] {
            if files.get(&path)?.is_none() {
                return None;
            }
        }
        Some(Self {
            files: files
                .into_iter()
                .map(|(path, wire)| {
                    if !relative_path(&path) {
                        return None;
                    }
                    Some((repo.join(path), wire))
                })
                .collect::<Option<Vec<_>>>()?,
            body: Arc::from(value.value.to_owned()),
        })
    }
}

type DirectoryEntries = HashMap<String, Option<Generation>>;

struct Probe<'a> {
    shared: &'a HashMap<PathBuf, DirectoryEntries>,
    directories: HashMap<PathBuf, DirectoryEntries>,
    safe_parents: HashSet<PathBuf>,
}

impl Probe<'_> {
    fn stamp(&mut self, repo: &Path, path: &Path) -> Option<Option<Generation>> {
        let parent = path.parent()?;
        let mut verified = Vec::new();
        for part in parent.ancestors().take_while(|part| part.starts_with(repo)) {
            if self.safe_parents.contains(part) {
                break;
            }
            if safe_directory(part).is_none() {
                // Missing paths are evidence too. An existing redirected or
                // inaccessible directory invalidates the entire projection.
                if part
                    .symlink_metadata()
                    .is_err_and(|e| e.kind() == std::io::ErrorKind::NotFound)
                {
                    return file_generation(path).filter(Option::is_none);
                }
                return None;
            }
            verified.push(part.to_owned());
        }
        self.safe_parents.extend(verified);
        let files = match self.shared.get(parent) {
            Some(files) => files,
            None => {
                if !self.directories.contains_key(parent) {
                    self.directories
                        .insert(parent.to_owned(), directory(parent)?);
                }
                self.directories.get(parent)?
            }
        };
        let name = path.file_name()?.to_str()?;
        if let Some(stamp) = files.get(name) {
            return Some(Some((*stamp)?));
        }
        #[cfg(windows)]
        if let Some((_, stamp)) = files.iter().find(|(key, _)| key.eq_ignore_ascii_case(name)) {
            return Some(Some((*stamp)?));
        }
        if name.is_ascii() || !cfg!(windows) {
            Some(None)
        } else {
            file_generation(path)
        }
    }

    fn generation(&mut self, repo: &Path, path: &Path) -> Option<Option<[u64; 6]>> {
        Some(self.stamp(repo, path)?.map(Generation::wire))
    }
}

fn registry_entries(registry: &Path) -> Option<Vec<(String, Generation)>> {
    ordered_directory(registry)?
        .into_iter()
        .filter(|(name, _)| {
            name.ends_with(".json")
                || (cfg!(windows) && name.to_ascii_lowercase().ends_with(".json"))
        })
        .map(|(name, generation)| Some((name, generation?)))
        .collect()
}

fn py_string<'a>(value: Option<&'a Value>, missing: &'static str) -> Option<&'a str> {
    match value {
        Some(Value::Null) | None => Some(missing),
        Some(value) => value.as_str(),
    }
}

fn canonical_module(value: Option<&Value>) -> Option<String> {
    let module = if value == Some(&Value::Null) {
        "none"
    } else {
        py_string(value, "")?
    };
    let module = module.trim().to_lowercase();
    Some(if module == "wfa" {
        "validation_workflow".to_owned()
    } else {
        module
    })
}

fn hidden_sample(row: &Value) -> Option<bool> {
    let markers = ["multi_asset_sample", "sample-monthly-top2", "aaa-bbb-ccc"];
    for field in ["config_filename", "display_label", "semantic_label"] {
        let label = py_string(row.get(field), "")?.to_lowercase();
        if markers.iter().any(|marker| label.contains(marker)) {
            return Some(true);
        }
    }
    Some(false)
}

fn group_metrics(rows: Vec<Value>) -> Option<Value> {
    let mut indices = HashMap::new();
    let mut groups: Vec<Vec<Value>> = Vec::new();
    for row in rows {
        let series = row["series_id"].as_str()?.to_owned();
        let index = *indices.entry(series).or_insert_with(|| {
            groups.push(Vec::new());
            groups.len() - 1
        });
        groups[index].push(row);
    }
    let identity = |row: &Value| {
        Some((
            py_string(row.get("created_at"), "None")?.to_owned(),
            row["run_id"].as_str()?.to_owned(),
        ))
    };
    let mut result = Vec::new();
    for group in groups {
        let ids = group.iter().map(identity).collect::<Option<Vec<_>>>()?;
        let latest = ids.iter().max()?;
        let count = group.len();
        for (mut row, id) in group.into_iter().zip(&ids) {
            row["history_count"] = json!(count);
            row["is_latest"] = json!(id.1 == latest.1);
            result.push((id.0.clone(), row));
        }
    }
    result.sort_by(|a, b| b.0.cmp(&a.0));
    Some(Value::Array(
        result.into_iter().map(|(_, row)| row).collect(),
    ))
}

fn command(rows: &[RegistryRow<'_>], successful: Vec<Arc<RawValue>>) -> Option<CommandProjection> {
    let mut latest_result = None;
    let mut latest_metrics = None;
    let mut completed = HashMap::new();
    let mut failed = HashMap::new();
    for (_, row, module) in rows {
        let run = row["run_id"].as_str()?;
        let status = row["status"].as_str().unwrap_or("");
        if latest_result.is_none()
            && (matches!(status, "completed" | "partial")
                || !py_string(Some(&row["config_filename"]), "None")?
                    .trim()
                    .is_empty())
        {
            latest_result = Some(row);
        }
        if module == "autorunner" && latest_metrics.is_none() {
            latest_metrics = Some(run);
        }
        let name = if module.is_empty() {
            "unknown"
        } else {
            module.as_str()
        };
        if status == "completed" {
            *completed.entry(name).or_insert(0) += 1;
        } else if status == "failed" {
            *failed.entry(name).or_insert(0) += 1;
        }
    }
    let latest_time = match latest_result {
        Some(row) => {
            let completed = py_string(row.get("completed_at"), "")?;
            if completed.is_empty() {
                py_string(row.get("created_at"), "")?
            } else {
                completed
            }
        }
        None => "",
    };
    let metadata = json!({
        "latest_metrics_run_id": latest_metrics,
        "resource_snapshot": {
            "successful_runs": successful.len(), "failed_runs": failed.values().sum::<usize>(),
            "completed_by_module": completed, "failed_by_module": failed,
            "latest_result_time": latest_time,
        },
    });
    Some(CommandProjection {
        successful_runs: Arc::from(serde_json::value::to_raw_value(&successful).ok()?),
        metadata,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn write(root: &Path, path: &str, value: Value) {
        let path = root.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, serde_json::to_vec(&value).unwrap()).unwrap();
    }

    fn project(repo: &Path, run: &str, kind: &str, value: Value) {
        let mut files = serde_json::Map::new();
        for folder in ["run_registry", "result_packages"] {
            let path = format!("outputs/app/{folder}/{run}.json");
            files.insert(
                path.clone(),
                json!(file_generation(&repo.join(path)).unwrap().unwrap().wire()),
            );
        }
        if kind == "metrics" {
            let path = "workspace/runs/strategy.json";
            if !repo.join(path).exists() {
                write(repo, path, json!({"strategy": 1}));
            }
            files.insert(
                path.to_owned(),
                json!(file_generation(&repo.join(path)).unwrap().unwrap().wire()),
            );
        }
        write(
            repo,
            &format!("outputs/app/read_side/{kind}/{run}.json"),
            json!({
                "schema_version": "desktop_run_projection.v1",
                "run_id": run, "kind": kind, "files": files, "value": value,
            }),
        );
    }

    #[test]
    fn stat_runs_refresh_when_registry_or_package_generation_changes() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().canonicalize().unwrap();
        let root = repo.join("outputs/app");
        let path = "run_registry/factor.json";
        let mut reader = Registry::default();
        assert!(matches!(reader.get(&repo, View::Stat), Some(Snapshot::Stat(rows)) if rows.is_empty()));
        write(&root, path, json!({"run_id":"factor","module":"statanalyser","status":"partial","created_at":"2026-12-08"}));
        write(&root, "result_packages/factor.json", json!({}));
        assert!(reader.get(&repo, View::Stat).is_none());
        project(&repo, "factor", "stat", json!({"run_id":"factor", "status":"partial"}));
        assert!(matches!(reader.get(&repo, View::Stat), Some(Snapshot::Stat(rows)) if rows.len() == 1));
        write(&root, "result_packages/factor.json", json!({"changed":true}));
        assert!(reader.get(&repo, View::Stat).is_none());
        write(&root, path, json!({"run_id":"factor","module":"statanalyser","status":"failed","created_at":"2026-12-08"}));
        assert!(matches!(reader.get(&repo, View::Stat), Some(Snapshot::Stat(rows)) if rows.is_empty()));
    }

    #[test]
    fn registry_views_group_runs_count_statuses_and_invalidate_projections() {
        let temp = tempfile::tempdir().unwrap();
        // The watcher also observes the repository's parent for replacement.
        // Isolate that parent from other parallel tests' temporary directories.
        let repo = temp.path().join("repo");
        fs::create_dir(&repo).unwrap();
        let repo = repo.canonicalize().unwrap();
        let root = repo.join("outputs/app");
        for (run, module, status, date) in [
            ("old", "autorunner", "completed", "2026-11-01"),
            ("latest", "autorunner", "completed", "2026-11-03"),
            ("walk", "wfa", "completed", "2026-11-02"),
            ("failed", "wfa", "failed", "2026-11-04"),
        ] {
            write(
                &root,
                &format!("run_registry/{run}.json"),
                json!({
                    "run_id": run, "module": module, "status": status, "created_at": date,
                    "config_filename": "strategy.json",
                }),
            );
            if status == "completed" {
                write(
                    &root,
                    &format!("result_packages/{run}.json"),
                    json!({"run_id": run}),
                );
            }
        }
        let mut registry = Registry::default();
        assert!(registry.get(&repo, View::Metrics).is_none());
        assert!(registry.get(&repo, View::Command).is_none());
        assert!(registry.get(&repo, View::Wfa).is_none());
        for (run, date) in [("old", "2026-11-01"), ("latest", "2026-11-03")] {
            project(
                &repo,
                run,
                "metrics",
                json!({
                    "run_id": run, "created_at": date, "series_id": "series",
                    "strategy_summary": {}, "candidate_count": 1, "single_candidate_parameters": {},
                }),
            );
            project(
                &repo,
                run,
                "decorated",
                json!({"run_id": run, "display_label": run}),
            );
        }
        let walk = json!({"run_id": "walk", "selector_label": "Walk"});
        project(&repo, "walk", "wfa", walk.clone());
        let payload = |registry: &mut Registry, view| {
            serde_json::to_value(registry.get(&repo, view).unwrap()).unwrap()
        };
        assert_eq!(payload(&mut registry, View::Wfa), json!([walk]));
        let metrics = payload(&mut registry, View::Metrics);
        assert_eq!(
            metrics,
            json!([
                {"run_id": "latest", "created_at": "2026-11-03", "series_id": "series",
                 "strategy_summary": {}, "candidate_count": 1, "single_candidate_parameters": {},
                 "history_count": 2, "is_latest": true},
                {"run_id": "old", "created_at": "2026-11-01", "series_id": "series",
                 "strategy_summary": {}, "candidate_count": 1, "single_candidate_parameters": {},
                 "history_count": 2, "is_latest": false},
            ])
        );
        let command = serde_json::to_value(registry.command(&repo).unwrap()).unwrap();
        assert_eq!(
            command,
            json!({
                "successful_runs": [
                    {"run_id": "latest", "display_label": "latest"}, walk,
                    {"run_id": "old", "display_label": "old"},
                ],
                "latest_metrics_run_id": "latest",
                "resource_snapshot": {
                    "successful_runs": 3, "failed_runs": 1,
                    "completed_by_module": {"autorunner": 2, "validation_workflow": 1},
                    "failed_by_module": {"validation_workflow": 1},
                    "latest_result_time": "2026-11-04",
                },
            })
        );
        let mut first = registry.command(&repo).unwrap();
        let mut second = registry.command(&repo).unwrap();
        #[cfg(windows)]
        assert!(Arc::ptr_eq(&first.successful_runs, &second.successful_runs));
        let live = |session, count| {
            json!({
                "server_session_id": session, "server_started_at": "now",
                "rust_batch_services": {"status": session},
                "active_batches": [{"batch_id": session}],
                "resource_snapshot": {"cpu_count": 8, "scheduler_capacity": 2, "active_batch_count": count},
            })
        };
        first.merge_live(&live("one", 1)).unwrap();
        second.merge_live(&live("two", 2)).unwrap();
        assert_eq!(first.metadata["server_session_id"], "one");
        assert_eq!(second.metadata["active_batches"][0]["batch_id"], "two");
        assert_eq!(second.metadata["resource_snapshot"]["active_batch_count"], 2);
        assert_eq!(second.metadata["resource_snapshot"]["successful_runs"], 3);
        assert!(registry.command(&repo).unwrap().metadata.get("active_batches").is_none());
        let warm = registry.metrics_bytes(&repo).unwrap();
        assert_eq!(
            registry.metrics_bytes(&repo).unwrap().as_ptr(),
            warm.as_ptr()
        );
        #[cfg(windows)]
        let snapshot = root.join("run_snapshots/latest/strategy_run.json");
        write(&root, "run_snapshots/latest/strategy_run.json", json!({}));
        let created = registry.metrics_bytes(&repo).unwrap();
        assert_ne!(created.as_ptr(), warm.as_ptr());
        #[cfg(windows)]
        {
            fs::remove_file(snapshot).unwrap();
            assert_ne!(
                registry.metrics_bytes(&repo).unwrap().as_ptr(),
                created.as_ptr()
            );
        }
        write(&root, "artifact_manifests/latest.json", json!({"first": 1}));
        let manifest = registry.metrics_bytes(&repo).unwrap();
        assert_ne!(manifest.as_ptr(), created.as_ptr());
        write(&root, "artifact_manifests/latest.json", json!({"first": 2}));
        assert_ne!(
            registry.metrics_bytes(&repo).unwrap().as_ptr(),
            manifest.as_ptr()
        );
        write(
            &root,
            "result_packages/latest.json",
            json!({"changed": true}),
        );
        assert!(registry.get(&repo, View::Metrics).is_none());
        assert!(registry.command(&repo).is_none());
        assert!(registry.get(&repo, View::Wfa).is_some());
        let wfa = registry.wfa_bytes(&repo).unwrap();
        assert_eq!(serde_json::from_slice::<Value>(&wfa).unwrap(), json!([walk]));
        project(&repo, "walk", "wfa", json!({"run_id": "walk", "selector_label": "Changed"}));
        let refreshed = registry.wfa_bytes(&repo).unwrap();
        assert_ne!(refreshed, wfa);
    }

    #[test]
    fn metrics_cache_invalidates_when_config_evidence_changes() {
        let temp = tempfile::tempdir().unwrap();
        let repo = temp.path().canonicalize().unwrap();
        write(
            &repo,
            "outputs/app/run_registry/run.json",
            json!({
                "run_id":"run","module":"autorunner","status":"completed","config_filename":"strategy.json",
            }),
        );
        write(&repo, "outputs/app/result_packages/run.json", json!({}));
        project(
            &repo,
            "run",
            "metrics",
            json!({
                "run_id":"run","series_id":"series","strategy_summary":{},
            }),
        );
        let mut registry = Registry::default();
        assert!(registry.metrics_bytes(&repo).is_some());
        write(
            &repo,
            "workspace/runs/strategy.json",
            json!({"strategy": 2}),
        );
        assert!(registry.metrics_bytes(&repo).is_none());
    }
}
