use std::collections::BTreeMap;
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc,
};
use std::time::Instant;

use chrono::{Duration, NaiveDate};
use lo2cin4bt_core::{
    run_single_asset_next_open_position_decision_batch, run_single_asset_next_open_signal_batch,
    SingleAssetPositionDecisionBatchInput, SingleAssetPositionDecisionCandidateInput,
    SingleAssetSignalBatchInput, SingleAssetSignalCandidateInput, TimelineAccountingConfig,
};

fn dates(rows: usize) -> Vec<String> {
    let start = NaiveDate::from_ymd_opt(2017, 8, 17).expect("valid start date");
    (0..rows)
        .map(|index| {
            (start + Duration::days(index as i64))
                .format("%Y-%m-%d")
                .to_string()
        })
        .collect()
}

fn input(candidate_count: usize, row_count: usize) -> SingleAssetPositionDecisionBatchInput {
    let dates = dates(row_count);
    let open = (0..row_count)
        .map(|row| 100.0 + (row % 37) as f64 * 0.1)
        .collect::<Vec<_>>();
    let close = open.iter().map(|value| value * 1.001).collect::<Vec<_>>();
    let candidates = (0..candidate_count)
        .map(|index| SingleAssetPositionDecisionCandidateInput {
            candidate_id: format!("perf:parameter_matrix:candidate_{index}"),
            resolved_params: BTreeMap::from([("n".to_string(), (index + 10).to_string())]),
            entry_signal: (0..row_count).map(|row| row % (index + 2) == 0).collect(),
            position_weight_series: vec![1.0; row_count],
            hold_same_direction: false,
        })
        .collect();
    SingleAssetPositionDecisionBatchInput {
        config: TimelineAccountingConfig::default(),
        asset: "BTCUSDT".to_string(),
        dates,
        open,
        close,
        include_full_results: true,
        artifact_output_dir: None,
        artifact_run_id: None,
        candidates,
    }
}

fn signal_input(candidate_count: usize, row_count: usize) -> SingleAssetSignalBatchInput {
    let dates = dates(row_count);
    let open = (0..row_count)
        .map(|row| 100.0 + (row % 37) as f64 * 0.1)
        .collect::<Vec<_>>();
    let close = open.iter().map(|value| value * 1.001).collect::<Vec<_>>();
    let candidates = (0..candidate_count)
        .map(|index| SingleAssetSignalCandidateInput {
            candidate_id: format!("perf:parameter_matrix:signal_{index}"),
            resolved_params: BTreeMap::from([("n".to_string(), (index + 10).to_string())]),
            entry_signal: (0..row_count).map(|row| row % (index + 2) == 0).collect(),
            exit_signal: (0..row_count).map(|row| row % (index + 3) == 0).collect(),
            target_weight: 1.0,
        })
        .collect();
    SingleAssetSignalBatchInput {
        config: TimelineAccountingConfig::default(),
        asset: "BTCUSDT".to_string(),
        dates,
        open,
        close,
        include_full_results: true,
        artifact_output_dir: None,
        artifact_run_id: None,
        candidates,
    }
}

fn run_signal_case(candidate_count: usize, export_artifacts: bool) {
    let output_dir = export_artifacts.then(|| {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-rust-signal-matrix-perf-{}-{}",
            std::process::id(),
            candidate_count
        ));
        let _ = std::fs::remove_dir_all(&path);
        path
    });
    let mut fixture = signal_input(candidate_count, 3287);
    fixture.artifact_output_dir = output_dir
        .as_ref()
        .map(|path| path.to_string_lossy().to_string());
    fixture.artifact_run_id = export_artifacts.then(|| format!("signal_perf_{candidate_count}"));
    let started = Instant::now();
    let summary = run_single_asset_next_open_signal_batch(fixture)
        .expect("offline signal performance fixture should run");
    let elapsed_ms = started.elapsed().as_millis();
    assert_eq!(summary.candidate_count, candidate_count);
    assert_eq!(summary.results.len(), candidate_count);
    if export_artifacts {
        assert!(summary
            .results
            .iter()
            .all(|result| result.timeline.is_none()));
        assert!(summary.artifact_bundle.is_some());
    } else {
        assert!(summary
            .results
            .iter()
            .all(|result| result.timeline.is_some()));
    }
    println!(
        "rust_signal_matrix_phase_timing candidates={} rows=3287 full_audit=true export_artifacts={} elapsed_ms={}",
        candidate_count, export_artifacts, elapsed_ms
    );
    if let Some(path) = output_dir {
        let _ = std::fs::remove_dir_all(path);
    }
}

fn run_case(candidate_count: usize, export_artifacts: bool) {
    let output_dir = export_artifacts.then(|| {
        let path = std::env::temp_dir().join(format!(
            "lo2cin4bt-rust-matrix-perf-{}-{}",
            std::process::id(),
            candidate_count
        ));
        let _ = std::fs::remove_dir_all(&path);
        path
    });
    let mut fixture = input(candidate_count, 3287);
    fixture.artifact_output_dir = output_dir
        .as_ref()
        .map(|path| path.to_string_lossy().to_string());
    fixture.artifact_run_id = export_artifacts.then(|| format!("perf_{candidate_count}"));
    let started = Instant::now();
    let summary = run_single_asset_next_open_position_decision_batch(fixture)
        .expect("offline performance fixture should run");
    let elapsed_ms = started.elapsed().as_millis();
    assert_eq!(summary.candidate_count, candidate_count);
    assert_eq!(summary.results.len(), candidate_count);
    if export_artifacts {
        assert!(summary
            .results
            .iter()
            .all(|result| result.timeline.is_none()));
        assert!(summary.artifact_bundle.is_some());
    } else {
        assert!(summary
            .results
            .iter()
            .all(|result| result.timeline.is_some()));
    }
    println!(
        "rust_matrix_phase_timing candidates={} rows=3287 full_audit=true export_artifacts={} elapsed_ms={}",
        candidate_count, export_artifacts, elapsed_ms
    );
    if let Some(path) = output_dir {
        let _ = std::fs::remove_dir_all(path);
    }
}

#[cfg(windows)]
#[repr(C)]
struct ProcessMemoryCounters {
    cb: u32,
    page_fault_count: u32,
    peak_working_set_size: usize,
    working_set_size: usize,
    quota_peak_paged_pool_usage: usize,
    quota_paged_pool_usage: usize,
    quota_peak_non_paged_pool_usage: usize,
    quota_non_paged_pool_usage: usize,
    pagefile_usage: usize,
    peak_pagefile_usage: usize,
}

#[cfg(windows)]
#[link(name = "psapi")]
unsafe extern "system" {
    fn GetCurrentProcess() -> *mut std::ffi::c_void;
    fn GetProcessMemoryInfo(
        process: *mut std::ffi::c_void,
        counters: *mut ProcessMemoryCounters,
        size: u32,
    ) -> i32;
}

#[cfg(windows)]
fn process_working_set_bytes() -> usize {
    let mut counters = ProcessMemoryCounters {
        cb: std::mem::size_of::<ProcessMemoryCounters>() as u32,
        page_fault_count: 0,
        peak_working_set_size: 0,
        working_set_size: 0,
        quota_peak_paged_pool_usage: 0,
        quota_paged_pool_usage: 0,
        quota_peak_non_paged_pool_usage: 0,
        quota_non_paged_pool_usage: 0,
        pagefile_usage: 0,
        peak_pagefile_usage: 0,
    };
    // The Windows API fills a stack-owned fixed-layout structure.
    unsafe {
        if GetProcessMemoryInfo(GetCurrentProcess(), &mut counters, counters.cb) != 0 {
            counters.working_set_size
        } else {
            0
        }
    }
}

#[cfg(not(windows))]
fn process_working_set_bytes() -> usize {
    0
}

fn run_streaming_measurement_case(candidate_count: usize) -> (u128, usize, usize, usize, usize) {
    let output_dir = std::env::temp_dir().join(format!(
        "lo2cin4bt-rust-streaming-measurement-{}-{}",
        std::process::id(),
        candidate_count
    ));
    let _ = std::fs::remove_dir_all(&output_dir);
    let mut fixture = input(candidate_count, 3287);
    fixture.include_full_results = true;
    fixture.artifact_output_dir = Some(output_dir.to_string_lossy().to_string());
    fixture.artifact_run_id = Some(format!("streaming_measurement_{candidate_count}"));

    let stop = Arc::new(AtomicBool::new(false));
    let peak = Arc::new(AtomicUsize::new(process_working_set_bytes()));
    let sampler_stop = Arc::clone(&stop);
    let sampler_peak = Arc::clone(&peak);
    let sampler = std::thread::spawn(move || {
        while !sampler_stop.load(Ordering::Relaxed) {
            sampler_peak.fetch_max(process_working_set_bytes(), Ordering::Relaxed);
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        sampler_peak.fetch_max(process_working_set_bytes(), Ordering::Relaxed);
    });

    let started = Instant::now();
    let summary = run_single_asset_next_open_position_decision_batch(fixture)
        .expect("offline streaming measurement fixture should run");
    let elapsed_ms = started.elapsed().as_millis();
    stop.store(true, Ordering::Relaxed);
    sampler.join().expect("RSS sampler should stop");

    let mut artifact_bytes = 0usize;
    let mut artifact_files = 0usize;
    for entry in walkdir(&output_dir) {
        artifact_files += 1;
        artifact_bytes += entry.metadata().expect("artifact metadata").len() as usize;
    }
    let response_bytes = serde_json::to_vec(&summary)
        .expect("compact response is serializable")
        .len();
    assert_eq!(summary.candidate_count, candidate_count);
    assert!(summary.artifact_bundle.is_some());
    assert!(summary
        .results
        .iter()
        .all(|result| result.timeline.is_none()));
    let peak_bytes = peak.load(Ordering::Relaxed);
    println!(
        "rust_streaming_memory_measurement candidates={} rows=3287 elapsed_ms={} peak_rss_bytes={} response_bytes={} artifact_bytes={} artifact_files={}",
        candidate_count, elapsed_ms, peak_bytes, response_bytes, artifact_bytes, artifact_files
    );
    let _ = std::fs::remove_dir_all(&output_dir);
    (
        elapsed_ms,
        peak_bytes,
        response_bytes,
        artifact_bytes,
        artifact_files,
    )
}

fn walkdir(root: &std::path::Path) -> Vec<std::path::PathBuf> {
    let mut files = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let Ok(entries) = std::fs::read_dir(path) else {
            continue;
        };
        for entry in entries.flatten() {
            let child = entry.path();
            if child.is_dir() {
                pending.push(child);
            } else {
                files.push(child);
            }
        }
    }
    files
}

#[test]
#[ignore = "bounded offline 20/100/400 streaming memory measurement"]
fn measures_streaming_memory_20_100_400() {
    let measurements = [20, 100, 400]
        .into_iter()
        .map(run_streaming_measurement_case)
        .collect::<Vec<_>>();
    let peak = measurements.iter().map(|item| item.1).max().unwrap_or(0);
    assert!(
        peak == 0 || peak < 1_500_000_000,
        "streaming RSS exceeded 1.5GB: {peak}"
    );
}

#[test]
#[ignore = "bounded offline performance measurement"]
fn measures_two_and_twenty_candidate_full_audit() {
    run_signal_case(2, false);
    run_signal_case(20, false);
    run_signal_case(2, true);
    run_signal_case(20, true);
    run_case(2, false);
    run_case(20, false);
    run_case(2, true);
    run_case(20, true);
}
