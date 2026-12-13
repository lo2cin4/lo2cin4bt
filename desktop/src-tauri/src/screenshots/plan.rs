use std::collections::HashSet;
use std::fs;
use std::io::{self, Read};

use serde::Deserialize;
use serde_json::{json, Value};

use super::{created_at, png_dimensions, wire_path, CaptureRequest, Staging};

const STANDARD: &str = include_str!("../../../../app/contracts/screenshot-bundle-v1.contract.json");
const PERPETUAL: &str =
    include_str!("../../../../app/contracts/perpetual-screenshot-bundle-v1.contract.json");

#[derive(Deserialize)]
pub(super) struct Plan {
    schema_version: String,
    plan_schema_version: Option<String>,
    pub(super) captures: Vec<Capture>,
    #[serde(skip)]
    pub(super) materialization: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(super) enum Route {
    Overview,
    ParameterMatrix,
    Backtest,
}

impl Route {
    pub(super) fn path(self) -> &'static str {
        match self {
            Self::Overview => "/metrics",
            Self::ParameterMatrix => "/metrics/parameter-matrix",
            Self::Backtest => "/metrics/backtests",
        }
    }
}

#[derive(Deserialize)]
pub(super) struct Capture {
    pub(super) filename: String,
    pub(super) route: Route,
    pub(super) sections: [String; 1],
    pub(super) required: Option<bool>,
    materializations: Option<Vec<String>>,
    result_types: Option<Vec<String>>,
}

#[derive(Debug)]
pub(super) enum Outcome {
    Captured,
    Skipped(String),
}

impl Plan {
    pub(super) fn load(result_type: &str, materialization: &str) -> io::Result<Self> {
        let perpetual = result_type == "usdt_perpetual";
        let mut plan: Self = serde_json::from_str(if perpetual { PERPETUAL } else { STANDARD })?;
        if perpetual {
            if !matches!(materialization, "full" | "summary_only") {
                return Err(io::Error::other(
                    "Screenshot materialization is unsupported",
                ));
            }
            plan.materialization = Some(materialization.to_owned());
        }
        plan.captures.retain(|capture| {
            if perpetual {
                capture
                    .materializations
                    .as_ref()
                    .is_some_and(|modes| modes.iter().any(|mode| mode == materialization))
            } else {
                capture
                    .result_types
                    .as_ref()
                    .is_none_or(|types| types.iter().any(|kind| kind == result_type))
            }
        });
        let plain_name = |name: &str| {
            !name.is_empty()
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"_-".contains(&byte))
        };
        let mut files = HashSet::new();
        if plan.captures.is_empty()
            || plan.plan_schema_version.is_some() != perpetual
            || plan.captures.iter().any(|capture| {
                capture.required.is_some() != perpetual
                    || !capture
                        .filename
                        .strip_suffix(".png")
                        .is_some_and(plain_name)
                    || !files.insert(&capture.filename)
                    || !plain_name(&capture.sections[0])
            })
        {
            return Err(io::Error::other(
                "Screenshot bundle contract has invalid or duplicate PNG files",
            ));
        }
        Ok(plan)
    }

    pub(super) fn manifest(
        &self,
        request: &CaptureRequest,
        staging: &Staging,
        outcome: &[Outcome],
    ) -> io::Result<(Value, Value)> {
        if outcome.len() != self.captures.len() {
            return Err(io::Error::other(
                "Screenshot results do not account for the selected plan",
            ));
        }
        let mut files = Vec::new();
        let mut captures = Vec::new();
        let mut skipped = Vec::new();
        for (capture, state) in self.captures.iter().zip(outcome) {
            let name = &capture.filename;
            let (status, reason) = match state {
                Outcome::Captured => {
                    let path = staging.path.join(name);
                    let metadata = path.symlink_metadata()?;
                    let mut header = [0; 24];
                    if !metadata.is_file()
                        || crate::authoring::redirected(&path)
                        || fs::File::open(path)?.read_exact(&mut header).is_err()
                        || png_dimensions(&header).is_none()
                    {
                        return Err(io::Error::other(format!("Invalid screenshot PNG: {name}")));
                    }
                    files.push(name);
                    ("captured", None)
                }
                Outcome::Skipped(reason)
                    if capture.required == Some(false) && !reason.trim().is_empty() =>
                {
                    skipped
                        .push(json!({"filename": name, "state": "unavailable", "reason": reason}));
                    ("skipped", Some(reason))
                }
                Outcome::Skipped(_) => {
                    return Err(io::Error::other(format!(
                        "Required screenshot is missing: {name}"
                    )))
                }
            };
            captures.push(json!({"filename": name, "sections": capture.sections, "status": status, "reason": reason}));
        }
        for entry in fs::read_dir(&staging.path)? {
            let entry = entry?;
            if !files.iter().any(|name| entry.file_name() == name.as_str()) {
                return Err(io::Error::other(
                    "Screenshot files differ from the captured result",
                ));
            }
        }
        let mut manifest = json!({
            "schema_version": self.schema_version,
            "capture_id": staging.id,
            "run_id": request.run,
            "backtest_id": request.candidate,
            "mosaic": request.mosaic,
            "created_at": created_at(),
            "files": files,
        });
        if let Some(materialization) = &self.materialization {
            manifest["result_type"] = json!("usdt_perpetual");
            manifest["result_materialization"] = json!(materialization);
            manifest["plan_schema_version"] = json!(self.plan_schema_version);
            manifest["skipped"] = json!(skipped);
            manifest["captures"] = json!(captures);
        }
        let mut response = manifest.clone();
        response["output_dir"] = json!(wire_path(&staging.final_path));
        response["files"] = json!(files
            .iter()
            .map(|name| wire_path(&staging.final_path.join(name)))
            .collect::<Vec<_>>());
        Ok((manifest, response))
    }
}
