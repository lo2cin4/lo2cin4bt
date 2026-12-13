use std::collections::HashMap;
use std::path::Path;

use bytes::Bytes;
use serde::Deserialize;

use super::filesystem::read;
use super::metrics::{verified_bytes, verified_json};
use super::saved_result_path::snapshot_relative;
use super::series::{track, unchanged, Evidence};
use super::{digest, manifest};

#[derive(Default)]
pub(super) struct Dashboards {
    rows: HashMap<String, (Evidence, Bytes)>,
}

impl Dashboards {
    pub(super) fn get(&mut self, root: &Path, run: &str) -> Option<Bytes> {
        if let Some((evidence, body)) = self.rows.get(run) {
            if unchanged(root, evidence) {
                return Some(body.clone());
            }
        }
        self.rows.remove(run);
        let mut evidence = Evidence::new();
        let commit = root.join("result_packages").join(format!("{run}.json"));
        let stamp = track(root, &commit, &mut evidence)?;
        let package = manifest(&read(root, &commit, stamp)?, run)?;
        super::track_registry_commit(root, run, &package, &mut evidence)?;
        if package.registry_commit_hash.is_some() {
            for (directory, kind) in [
                ("artifact_manifests", "artifact_manifest_json"),
                ("stage_status", "stage_status_json"),
            ] {
                let path = root.join(directory).join(format!("{run}.json"));
                let stamp = track(root, &path, &mut evidence)?;
                let (bytes, record) = verified_bytes(root, &path, stamp, &package)?;
                let value: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
                if record["artifact_type"] != kind || value["run_id"] != run {
                    return None;
                }
            }
        }
        let chart = root.join("chart_payloads").join(run);
        let projection = chart.join("wfa_dashboard_summary.json");
        let stamp = track(root, &projection, &mut evidence)?;
        let projection = verified_json(root, &projection, stamp, &package)?;
        if projection["schema_version"] != "wfa_dashboard_summary.v2" || projection["run_id"] != run
        {
            return None;
        }
        let dashboard = chart.join("wfa_dashboard_payload.json");
        let stamp = track(root, &dashboard, &mut evidence)?;
        let (_, dashboard_record) = verified_bytes(root, &dashboard, stamp, &package)?;
        let response = chart.join("wfa_dashboard_response.json");
        let stamp = track(root, &response, &mut evidence)?;
        let (body, response_record) = verified_bytes(root, &response, stamp, &package)?;
        let header: DashboardHeader<'_> = serde_json::from_slice(&body).ok()?;
        if dashboard_record["schema_version"] != "3.9"
            || dashboard_record["artifact_type"] != "wfa_dashboard_payload_json"
            || response_record["schema_version"] != "3.9"
            || response_record["artifact_type"] != "wfa_dashboard_response_json"
            || header.schema_version != "3.9"
            || header.contract_id != "lo2cin4bt-app-wfa-dashboard-payload-v1"
            || header.projection_revision != "saved_window_verdict.v4"
            || header.run_id != run
            || response_record["row_count"] != dashboard_record["row_count"]
            || dashboard_record["content_hash"]
                .as_str()?
                .strip_prefix("sha256:")?
                != projection["dashboard_hash"].as_str()?
            || response_record["content_hash"]
                .as_str()?
                .strip_prefix("sha256:")?
                != projection["response_hash"].as_str()?
        {
            return None;
        }
        let config = root.join("run_snapshots").join(run).join("wfa_run.json");
        let stamp = track(root, &config, &mut evidence)?;
        if digest(&read(root, &config, stamp)?) != projection["config_hash"].as_str()? {
            return None;
        }
        let sources = projection["source_hashes"].as_object()?;
        let records = package.records.iter().filter(|record| {
            matches!(
                record["artifact_type"].as_str(),
                Some("wfa_parquet" | "wfa_candidate_diagnostics_parquet" | "audit_sidecar")
            )
        });
        let mut references = projection["source_refs"]
            .as_array()?
            .iter()
            .map(|source| snapshot_relative(source.as_str()?, run))
            .collect::<Option<Vec<_>>>()?;
        let mut parquet = false;
        let mut count = 0;
        for record in records {
            let relative = record["relative_path"].as_str()?;
            if !relative.starts_with(&format!("run_snapshots/{run}/"))
                || sources.get(relative)? != &record["content_hash"] {
                return None;
            }
            let path = root.join(relative);
            let stamp = track(root, &path, &mut evidence)?;
            if stamp.size != record["size_bytes"].as_u64()?
                || record["content_hash"]
                    != format!("sha256:{}", digest(&read(root, &path, stamp)?))
            {
                return None;
            }
            let in_dashboard = references.iter().any(|reference| reference == relative);
            if record["artifact_type"] == "wfa_parquet" && in_dashboard {
                parquet = true;
            }
            if record["artifact_type"] == "wfa_candidate_diagnostics_parquet" && !in_dashboard {
                return None;
            }
            references.retain(|reference| reference != relative);
            count += 1;
        }
        if !parquet
            || count != sources.len()
            || !references.is_empty()
            || !unchanged(root, &evidence)
        {
            return None;
        }
        let body = Bytes::from(body);
        if self.rows.len() >= 16 {
            self.rows.clear();
        }
        self.rows.insert(run.to_owned(), (evidence, body.clone()));
        Some(body)
    }
}

#[derive(Deserialize)]
struct DashboardHeader<'a> {
    schema_version: &'a str,
    contract_id: &'a str,
    projection_revision: &'a str,
    run_id: &'a str,
}
