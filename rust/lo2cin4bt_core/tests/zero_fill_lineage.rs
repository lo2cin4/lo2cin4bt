use lo2cin4bt_core::cash_financial_artifact_writer::{write_cash_fill_lineage, CashFillLineageRow};
use std::path::PathBuf;

fn test_root(label: &str) -> PathBuf {
    let base = std::env::var_os("ZERO_LINEAGE_TEST_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    base.join(format!("lo2cin4bt-zero-lineage-{label}-{}-{nanos}", std::process::id()))
}

#[test]
fn empty_fills_produce_an_empty_typed_lineage() {
    let root = test_root("empty");
    std::fs::create_dir_all(&root).unwrap();
    let artifact = write_cash_fill_lineage(&root, "run", "candidate", "bundle", "events", &[])
        .expect("zero fills must produce an empty lineage artifact");
    assert_eq!(artifact.row_count, 0);
    assert!(artifact.path.is_file());
    assert!(artifact.manifest_path.is_file());
}

#[test]
fn nonempty_lineage_still_rejects_missing_and_duplicate_identity() {
    let root = test_root("invalid");
    std::fs::create_dir_all(&root).unwrap();
    let mut row = CashFillLineageRow {
        target_timing: None, fill_id: "fill".into(), execution_source_row_id: "source".into(),
        destination_row_id: "destination".into(), prior_capacity_source_row_id: "prior".into(),
        prior_capacity_source_identity: "identity".into(),
    };
    assert!(write_cash_fill_lineage(&root, "run", "candidate", "bundle", "events", &[row.clone(), row.clone()]).is_err());
    row.execution_source_row_id.clear();
    assert!(write_cash_fill_lineage(&root, "run", "candidate", "bundle", "events", &[row]).is_err());
}
