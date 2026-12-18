use lo2cin4bt_core::ml_alpha::ResearchRequest;
use std::path::Path;

// Re-seal both features with the same gap to check counting by origin, not column.
pub(super) fn cut_features(
    root: &Path,
    req: &mut ResearchRequest,
    symbol: &str,
    first: usize,
    last: usize,
) {
    use lo2cin4bt_core::{
        factor_store::{read_factor, seal_factor},
        pit_pipeline::{read_pit_parquet, BreakAction, Breakpoint, PitManifest, PitVersion},
    };
    let data = read_pit_parquet(&root.join("pit.parquet")).unwrap();
    for (i, path) in req.factors.get_mut(symbol).unwrap().iter_mut().enumerate() {
        let table = read_factor(path).unwrap();
        let grid: Vec<_> = table.rows.iter().map(|r| r.decision_ts).collect();
        let mut series = table.manifest.pit_policy;
        let cut = Breakpoint {
            start: chrono::DateTime::from_timestamp_nanos(grid[first]).date_naive(),
            end: chrono::DateTime::from_timestamp_nanos(grid[last]).date_naive(),
            action: BreakAction::Cut,
        };
        for policy in series.values_mut() {
            policy.breakpoints.push(cut);
        }
        let policy = PitManifest {
            schema_version: PitVersion::V1,
            source_sha256: data.source_sha256().into(),
            series,
        };
        *path = root.join(format!("cut-{i}"));
        seal_factor(path, &table.manifest.spec, &data, &policy, &grid).unwrap();
    }
}
